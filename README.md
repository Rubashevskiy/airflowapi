# airflowapi


airflowapi

Go-клиент для взаимодействия с Apache Airflow REST API v2 с поддержкой автоматического обновления JWT-токена, повторных попыток (retries) и идемпотентного запуска DAG.

Возможности

• Авторизация и автообновление токена: автоматическое получение токена через /auth/token и прозрачный рефреш при получении 401 Unauthorized.
• Устойчивость к сетевым сбоям: настраиваемые ретраи (MaxRetries, RetryDelay) и таймауты запросов (RequestTimeout).
• Идемпотентный запуск DAG: генерация уникального dag_run_id с префиксом go_client__ и корректная обработка 409 Conflict при повторной отправке после обрыва соединения.
• Управление состоянием: получение метаданных DAG, постановка на паузу / снятие с паузы, запуск с передачей conf и поллинг статуса до завершения.

Установка

bash
go get github.com/Rubashevskiy/airflowapi


Быстрый старт


1. Инициализация клиента

go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Rubashevskiy/airflowapi"
)

func main() {
	client, logMsg := airflowapi.NewClient(airflowapi.ClientConfig{
		BaseURL:        "http://localhost:8080",
		User:           "airflow",
		Password:       "airflow",
		MaxRetries:     3,
		RetryDelay:     500 * time.Millisecond,
		RequestTimeout: 10 * time.Second,
	})
	if logMsg != nil {
		log.Fatalf("Ошибка инициализации клиента: %s", logMsg.String())
	}

	ctx := context.Background()

	// Получение информации о DAG
	dag, logMsg := client.GetDag(ctx, "example_bash_operator")
	if logMsg != nil {
		log.Fatalf("Ошибка GetDag: %s", logMsg.String())
	}
	fmt.Printf("DAG: %s, на паузе: %v\n", dag.DagID, dag.IsPaused)
}


2. Управление паузой (Pause / Unpause)

go
// Снять DAG с паузы
if logMsg := client.SetPaused(ctx, "example_bash_operator", false); logMsg != nil {
	log.Fatalf("Ошибка снятия с паузы: %s", logMsg.String())
}


3. Запуск DAG с параметрами и ожидание завершения

В качестве conf можно передать любую структуру или map[string]any, которая сериализуется в JSON:
go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
defer cancel()

// Передаём параметры в dag_run.conf
conf := map[string]any{
	"sleep":  10,
	"status": true,
}

run, logMsg := client.TriggerDag(ctx, "example_bash_operator", conf)
if logMsg != nil {
	log.Fatalf("Ошибка запуска DAG: %s", logMsg.String())
}
fmt.Printf("Запущен Run ID: %s (статус: %s)\n", run.DagRunID, run.State)

// Ожидаем завершения с интервалом опроса 2 секунды
finalRun, logMsg := client.WaitForCompletion(ctx, "example_bash_operator", run.DagRunID, 2*time.Second)
if logMsg != nil {
	log.Fatalf("Ошибка ожидания выполнения: %s", logMsg.String())
}

fmt.Printf("DAG завершился со статусом: %s\n", finalRun.State)


Тестирование


Unit-тесты

Запускаются без поднятого сервера Airflow (используют net/http/httptest):
bash
go test -v -race ./...


Интеграционные тесты

Проверяют работу клиента против реального локального или тестового инстанса Airflow (помечены тегом сборки integration):
bash
AIRFLOW_URL=http://localhost:8080 \
AIRFLOW_USER=airflow \
AIRFLOW_PASSWORD=airflow \
AIRFLOW_TEST_DAG=example_bash_operator \
go test -v -tags=integration -run TestIntegration ./...


Переменная окружения	Описание	Значение по умолчанию
AIRFLOW_URL
	Базовый URL веб-сервера / API Airflow	http://localhost:8080
AIRFLOW_USER
	Имя пользователя для /auth/token	airflow
AIRFLOW_PASSWORD
	Пароль пользователя	airflow
AIRFLOW_TEST_DAG
	ID тестового DAG для проверки запуска	example_bash_operator

Интеграционные тестыЭкспортировать в Таблицы

Лицензия

Проект распространяется под лицензией MIT. Подробнее см. в файле
airflowapi

Go-клиент для взаимодействия с Apache Airflow REST API v2 с поддержкой автоматического обновления JWT-токена, повторных попыток (retries) и идемпотентного запуска DAG.

Возможности

• Авторизация и автообновление токена: автоматическое получение токена через /auth/token и прозрачный рефреш при получении 401 Unauthorized.
• Устойчивость к сетевым сбоям: настраиваемые ретраи (MaxRetries, RetryDelay) и таймауты запросов (RequestTimeout).
• Идемпотентный запуск DAG: генерация уникального dag_run_id с префиксом go_client__ и корректная обработка 409 Conflict при повторной отправке после обрыва соединения.
• Управление состоянием: получение метаданных DAG, постановка на паузу / снятие с паузы, запуск с передачей conf и поллинг статуса до завершения.

Установка

bash
go get github.com/Rubashevskiy/airflowapi


Быстрый старт


1. Инициализация клиента

go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Rubashevskiy/airflowapi"
)

func main() {
	client, logMsg := airflowapi.NewClient(airflowapi.ClientConfig{
		BaseURL:        "http://localhost:8080",
		User:           "airflow",
		Password:       "airflow",
		MaxRetries:     3,
		RetryDelay:     500 * time.Millisecond,
		RequestTimeout: 10 * time.Second,
	})
	if logMsg != nil {
		log.Fatalf("Ошибка инициализации клиента: %s", logMsg.String())
	}

	ctx := context.Background()

	// Получение информации о DAG
	dag, logMsg := client.GetDag(ctx, "example_bash_operator")
	if logMsg != nil {
		log.Fatalf("Ошибка GetDag: %s", logMsg.String())
	}
	fmt.Printf("DAG: %s, на паузе: %v\n", dag.DagID, dag.IsPaused)
}


2. Управление паузой (Pause / Unpause)

go
// Снять DAG с паузы
if logMsg := client.SetPaused(ctx, "example_bash_operator", false); logMsg != nil {
	log.Fatalf("Ошибка снятия с паузы: %s", logMsg.String())
}


3. Запуск DAG с параметрами и ожидание завершения

В качестве conf можно передать любую структуру или map[string]any, которая сериализуется в JSON:
go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
defer cancel()

// Передаём параметры в dag_run.conf
conf := map[string]any{
	"sleep":  10,
	"status": true,
}

run, logMsg := client.TriggerDag(ctx, "example_bash_operator", conf)
if logMsg != nil {
	log.Fatalf("Ошибка запуска DAG: %s", logMsg.String())
}
fmt.Printf("Запущен Run ID: %s (статус: %s)\n", run.DagRunID, run.State)

// Ожидаем завершения с интервалом опроса 2 секунды
finalRun, logMsg := client.WaitForCompletion(ctx, "example_bash_operator", run.DagRunID, 2*time.Second)
if logMsg != nil {
	log.Fatalf("Ошибка ожидания выполнения: %s", logMsg.String())
}

fmt.Printf("DAG завершился со статусом: %s\n", finalRun.State)


Тестирование


Unit-тесты

Запускаются без поднятого сервера Airflow (используют net/http/httptest):
bash
go test -v -race ./...


Интеграционные тесты

Проверяют работу клиента против реального локального или тестового инстанса Airflow (помечены тегом сборки integration):
bash
AIRFLOW_URL=http://localhost:8080 \
AIRFLOW_USER=airflow \
AIRFLOW_PASSWORD=airflow \
AIRFLOW_TEST_DAG=example_bash_operator \
go test -v -tags=integration -run TestIntegration ./...


Переменная окружения	Описание	Значение по умолчанию
AIRFLOW_URL
	Базовый URL веб-сервера / API Airflow	http://localhost:8080
AIRFLOW_USER
	Имя пользователя для /auth/token	airflow
AIRFLOW_PASSWORD
	Пароль пользователя	airflow
AIRFLOW_TEST_DAG
	ID тестового DAG для проверки запуска	example_bash_operator

Интеграционные тестыЭкспортировать в Таблицы

Лицензия

Проект распространяется под лицензией MIT. Подробнее см. в файле LICENSE.
