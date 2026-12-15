# gateway-mesh

Fintech-платформа на микросервисах на Go: API-шлюз перед одиннадцатью доменными
сервисами (auth, user, wallet, billing, notification, analytics, risk, audit, payments, fx, recon)
и симулятором процессинга,
взаимодействующими по gRPC, координируемыми через Consul, слабо связанными
через Kafka, с отдельной базой Postgres на каждый сервис и полным стеком
observability.

Каждый сервис реализован и работает, ни один не является заглушкой. Вся
система проверена end-to-end: `scripts/smoke_test.sh` прогоняет
регистрацию → логин → депозит/снятие/перевод в кошельке (с проверкой
идемпотентности и прав доступа) → выставление и оплату счёта (сага между
сервисами) → асинхронные уведомления и аналитику через Kafka — всё против
реального стека `docker compose up`.

Язык: English (`README.md`) · Русский (этот файл)

## С чего начать

```bash
docker compose up -d --build
bash scripts/smoke_test.sh
curl -s http://localhost:8080/health
```

Затем читайте в этом порядке (документы на английском, это основной язык
кода и комментариев в проекте):

1. **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — система целиком:
   топология, границы сервисов, правила корректности движения денег,
   event-driven дизайн, стек отказоустойчивости и все осознанные упрощения
   с путём их усложнения при необходимости.
2. **[docs/CODEBASE_GUIDE.md](docs/CODEBASE_GUIDE.md)** — где что лежит,
   слоистая архитектура `handler -> service -> repository`, как добавить
   новый gRPC-метод / доменное событие / сервис.
3. **[docs/API.md](docs/API.md)** — полная HTTP-поверхность, по каждому
   endpoint, с примерами запросов/ответов и моделью ошибок.
4. **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — запуск, наблюдение
   (логи/метрики/трейсы/алерты), playbook для инцидентов и реальная
   математика capacity planning для масштабирования под высокую нагрузку.
5. **[docs/GOLANG_GUIDE.md](docs/GOLANG_GUIDE.md)** — механика языка Go,
   на которую опирается этот код (горутины, context, интерфейсы, дженерики,
   embedding, оборачивание ошибок) — разобрано на реальном коде этого
   репозитория, а не в отрыве от него.
6. **[docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md)** — каждый паттерн
   здесь привязан к вопросу с system design интервью, который он отвечает,
   с явно проговоренными компромиссами.
7. **[docs/BIG_TECH_PROJECTS.ru.md](docs/BIG_TECH_PROJECTS.ru.md)** — карта
   из 24 production-проектов по distributed backend, storage, DevOps,
   cybersecurity, data, ML и AI с архитектурой, этапами и проверками.

## Каталог сервисов

| Сервис | Роль | Транспорт | Владеет |
|---|---|---|---|
| `gateway` | HTTP edge: JWT-аутентификация, распределённый rate limit, роутинг, нормализация ошибок | HTTP внутрь / gRPC наружу | ничем (stateless) |
| `auth` | Логин / регистрация / refresh, выпуск JWT | gRPC | ничем — делегирует в `user` |
| `user` | Личности и учётные данные | gRPC | `user_db` |
| `wallet` | Леджер: депозит / снятие / перевод, безопасно под конкурентной нагрузкой | gRPC | `wallet_db` |
| `billing` | Счета; оркестрирует оплату через `wallet` | gRPC | `billing_db` |
| `notification` | Kafka-консьюмер → лог уведомлений | gRPC (чтение) + Kafka | `notification_db` |
| `analytics` | Kafka-консьюмер → дневные агрегированные метрики | gRPC (чтение) + Kafka | `analytics_db` |
| `risk` | Антифрод для каждого исходящего платежа: лимиты суммы, частоты и дневной суммы, блок-лист | gRPC | `risk_db` + счётчики в Redis |
| `audit` | Kafka-консьюмер → неизменяемый журнал всех событий в хеш-цепочке с проверкой подделки | gRPC (админ) + Kafka | `audit_db` |
| `payments` | Пополнения и выплаты через внешний PSP: подписанные вебхуки, саги с компенсацией (неудачная выплата возвращается), реконсиляция | gRPC + HTTP-вебхук | `payments_db` |
| `fx` | Конвертация между кошельками пользователя: курсы, котировки с TTL, однократное исполнение | gRPC | `fx_db` |
| `recon` | Сверка между сервисами: payments, payouts и fx против журнала wallet, балансы против журнала; алерты | gRPC (админ) | читает реплики |
| `psp-sim` | Симулятор процессинга: асинхронный результат, HMAC-подпись, повторные и дублированные вебхуки | HTTP | память |

Инфраструктура: Postgres (один инстанс, отдельная база на сервис), Kafka
(KRaft, один брокер), Consul (service discovery), Redis (распределённый
rate limit), Prometheus + Grafana (метрики), Jaeger (трейсинг).

## Что реально реализовано

- **Движение денег**: леджер в стиле double-entry, блокировка строк
  `SELECT ... FOR UPDATE`, защита от deadlock фиксированным порядком
  блокировок при переводах, идемпотентность через уникальный индекс (как у
  Stripe — безопасные повторные запросы клиента).
- **Согласованность между сервисами**: оплата billing → wallet — это сага
  (списание, затем фиксация статуса, безопасно повторяемая), а не
  распределённая транзакция.
- **Событийные побочные эффекты**: один топик Kafka, партиционированный по
  aggregate ID, с fan-out в независимые consumer group для уведомлений и
  аналитики — обе идемпотентны при повторной доставке Kafka (at-least-once).
- **Отказоустойчивость**: каждый межсервисный gRPC-вызов проходит через
  retry (backoff с jitter, только для временных кодов ошибок) + circuit
  breaker + распространение трейсинга OpenTelemetry (`pkg/resilience`).
- **Распределённый rate limit**: token bucket на Redis на уровне gateway
  (корректно работает при нескольких репликах gateway — in-memory лимитер
  так не может).
- **Observability**: RED-метрики + Prometheus + готовый дашборд Grafana,
  трейсы OpenTelemetry → Jaeger, структурированные логи с request ID,
  Prometheus alert rules в духе SLO.
- **Единая модель ошибок**: каждый ответ с ошибкой имеет вид
  `{"error": {"code", "message", "request_id"}}`; внутренние ошибки никогда
  не протекают наружу в сыром виде (это проверяется тестом).
- **12-factor конфигурация**: один загрузчик на основе env-переменных
  (`pkg/svcconfig`), используемый всеми сервисами.
- **Contract-first**: каждый сервис описан сначала в `.proto`
  (`make proto` перегенерирует stubs).
- **Покрыто тестами**: unit-тесты для чистой логики (классификация retry,
  JWT middleware, маппинг ошибок, валидация сумм), end-to-end smoke-тест
  для всего, что требует реальной БД/Kafka, и нагрузочный тест на k6
  (`loadtest/gateway_load_test.js`), моделирующий и штатную нагрузку с SLO,
  и намеренный всплеск перегрузки.
- **CI**: GitHub Actions (`.github/workflows/ci.yml`) — lint, vet, тесты с
  race-детектором, матрица Docker-сборки по всем семи сервисам, сканирование
  уязвимостей Trivy.
- **Готово к деплою**: один параметризованный `Dockerfile.service` для всех
  семи сервисов, `docker-compose.yml` для локальной разработки,
  `deploy/k8s/` (Kustomize) для кластера с HPA, PodDisruptionBudget и
  лимитами ресурсов.

См. `docs/ARCHITECTURE.md` §11 о том, что осознанно оставлено за рамками
(пока нет mTLS/service mesh, алертинга через Alertmanager) и почему — с указанным путём усложнения для каждого пункта.

## Highload и chaos-лаборатория

```bash
make docker-up-highload                     # N реплик каждого сервиса, LB, PgBouncer; per-IP лимит снят
make load-test-highload TARGET_RPS=3000     # нагрузочный тест в open model (k6)
make chaos                                  # убивает реплики / Kafka / Redis / Postgres под трафиком
```

Замеры, найденные узкие места и как они исправлены: `docs/OPERATIONS.md` §5a.

## Локальная разработка

Требования: Go 1.25+, Docker + Docker Compose.

```bash
make build          # go build каждого сервиса в bin/
make test           # unit-тесты, -race
make test-e2e       # scripts/smoke_test.sh против запущенного стека
make load-test      # нагрузочный тест k6 против запущенного стека
make proto          # перегенерировать *.pb.go после правки .proto (once: make tools)
make docker-up      # docker compose up -d --build
make docker-down    # docker compose down -v
```

Go-зависимости зафиксированы вендорингом (`vendor/`), чтобы сборка не
зависела от доступности module proxy — почему это так, см.
`docs/ARCHITECTURE.md` §11, а историю отладки — в `docs/GOLANG_GUIDE.md` §11.
