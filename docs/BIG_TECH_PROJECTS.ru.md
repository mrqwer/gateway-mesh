# Карта production-проектов для подготовки к Big Tech

Этот каталог предназначен не для коллекции одинаковых pet-проектов, а для
последовательного закрытия инженерных пробелов. Каждый проект моделирует реальную
систему, которую можно встретить в большой технологической компании. Реализовывать
все 24 проекта полностью не нужно: сильнее выглядят 4-6 законченных систем с
измерениями, историей решений и разбором отказов, чем 24 недоделанных репозитория.

`gateway-mesh` уже является хорошим первым проектом: он закрывает API gateway,
gRPC, discovery, события, денежную корректность, observability и базовую
отказоустойчивость. Следующие проекты должны добавлять новые классы задач, а не
копировать те же микросервисы под другими названиями.

## Как работать с каталогом

Для каждого выбранного проекта:

1. Сначала написать требования: функциональные, SLO, объём данных, RPS, модель
   отказов и бюджет стоимости.
2. Сделать минимальный работающий вертикальный срез без распределённости.
3. Добавлять сложность только после измерения реального ограничения.
4. Проверить correctness, нагрузку, отказ зависимостей и восстановление.
5. Завершить проект архитектурным документом, runbook, benchmark-отчётом и
   postmortem хотя бы одного искусственно вызванного инцидента.

Каждый проект должен уметь отвечать на пять вопросов:

- Что является источником истины?
- Какие гарантии consistency и delivery реально предоставляются?
- Что происходит при timeout, retry, duplicate, crash и network partition?
- Как система масштабируется в 10 и 100 раз?
- Какими метриками доказано, что она выполняет требования?

## Общий production-стандарт

Эти требования применяются ко всем проектам.

### Код и границы

- `cmd/` содержит только запуск и wiring.
- Бизнес-правила отделены от transport, storage и vendor SDK.
- Интерфейс вводится только при наличии реальной границы подмены.
- Контракты версионируются; breaking change имеет migration plan.
- Все внешние данные валидируются на границе доверия.
- Ошибки имеют стабильные machine-readable коды.
- Контекст, deadline и cancellation проходят через весь request path.

### Надёжность

- Retry применяется только к временным ошибкам и только к идемпотентным операциям.
- Есть timeout budget, backpressure, graceful shutdown и load shedding.
- Мутации защищены от повторов через idempotency key или естественную
  идемпотентность.
- Миграции совместимы с rolling deployment: expand, migrate, contract.
- Recovery проверяется практикой, а не только описанием.

### Наблюдаемость

- Structured logs с request/trace ID.
- RED-метрики для запросов, USE-метрики для ресурсов.
- Distributed tracing для критического пути.
- SLI, SLO и алерты, связанные с пользовательским эффектом.
- Dashboard показывает p50/p95/p99, throughput, errors, saturation и стоимость.

### Проверка

- Unit-тесты защищают бизнес-инварианты.
- Integration-тесты работают с настоящими инфраструктурными зависимостями.
- Contract-тесты защищают границы сервисов.
- Property-based/fuzz тесты используются для парсеров, протоколов и инвариантов.
- Load, spike, soak и fault-injection сценарии воспроизводимы одной командой.
- Benchmark хранит конфигурацию стенда и результаты, иначе числа несравнимы.

## Уровень 1. Распределённый backend

### 1. Глобальная платформа rate limiting и quotas

**Задача.** Ограничивать запросы по пользователю, API key, tenant, IP и endpoint
для тысяч gateway-реплик в нескольких регионах.

**Архитектура.** Edge proxy вызывает локальный rate-limit agent. Agent держит
горячие token buckets в памяти, а глобальные квоты координируются через Redis или
собственный sharded counter service. Control plane хранит политики, версионирует
их и рассылает snapshot/delta updates. Для межрегиональных лимитов выбирается
явная модель: строгая квота с дополнительной latency либо региональные бюджеты с
ограниченным oversubscription.

**Почему так.** Синхронный запрос в центральную базу на каждом HTTP-вызове создаёт
единую точку отказа и увеличивает latency. Локальное решение быстрое, но требует
понимания допустимой погрешности глобального лимита.

**Этапы.** In-memory token bucket -> Redis + атомарный Lua -> control plane и hot
reload -> multi-region budget allocation -> adaptive load shedding.

**Проверка.** Конкурентный тест на превышение квоты, hot-key benchmark, падение
Redis, рассинхронизация policy version, 10x traffic spike.

**Закрывает знания.** Distributed counters, consistency/availability trade-off,
hot keys, control/data plane, backpressure, fairness.

### 2. Распределённый планировщик задач

**Задача.** Запускать миллионы delayed, periodic и dependency-aware задач без
потерь и неконтролируемых дублей.

**Архитектура.** API записывает job definition в durable store. Scheduler shards
задачи по времени и tenant, выбирает due jobs и публикует их в очередь. Workers
берут lease, heartbeat-ят выполнение и подтверждают результат. Leader election
нужен только для владения шардом, а не для всей системы. Exactly-once не
обещается: применяется at-least-once delivery плюс идемпотентный handler.

**Почему так.** Crash между выполнением и acknowledgement неизбежно создаёт
повтор. Попытка скрыть это обещанием exactly-once обычно переносит дубли в менее
видимое место.

**Этапы.** Один scheduler + Postgres `SKIP LOCKED` -> очередь и workers -> leases,
retry/DLQ -> shard ownership -> priorities, quotas и DAG.

**Проверка.** Kill worker в каждой точке lifecycle, clock skew, poison job,
backlog recovery, starvation низкого приоритета.

**Закрывает знания.** Leases, leader election, scheduling, delivery semantics,
fair queues, distributed time.

### 3. Real-time messaging и presence platform

**Задача.** Чаты, delivery/read receipts, typing/presence и синхронизация истории
между устройствами.

**Архитектура.** WebSocket gateways держат соединения и публикуют команды в
partitioned log по `conversation_id`. Message service присваивает монотонную
позицию внутри диалога и сохраняет сообщения. Fan-out service доставляет online
пользователям и обновляет offline inbox. Presence хранится как TTL-состояние и не
имеет тех же гарантий, что сообщения.

**Почему так.** Глобальный порядок дорог и не нужен; порядок внутри диалога
достаточен. Presence эфемерен, поэтому его нельзя проектировать как финансовый
ledger.

**Этапы.** Один WebSocket server -> durable history -> partitioned delivery ->
multi-device cursors -> multi-region routing и abuse protection.

**Проверка.** Reconnect/resume, duplicate delivery, out-of-order packets, slow
consumer, миллион idle connections, региональный failover.

**Закрывает знания.** Long-lived connections, ordering scope, fan-out,
backpressure, ephemeral vs durable state.

### 4. Платформа совместного редактирования документов

**Задача.** Несколько пользователей одновременно меняют текст, видят курсоры и
получают одинаковый результат после offline-редактирования.

**Архитектура.** Session gateway принимает operations. В первой версии сервер
сериализует операции и применяет Operational Transformation; более сложная версия
использует CRDT. Append-only operation log является источником истории, snapshots
ускоряют загрузку. Presence и cursors идут по отдельному недолговечному каналу.

**Почему так.** Обычный last-write-wins теряет изменения. CRDT полезен при
децентрализованном offline merge, но OT проще для server-authoritative модели.

**Этапы.** Single-writer document -> OT для insert/delete -> snapshots и replay ->
offline clients -> CRDT как отдельное сравнительное исследование.

**Проверка.** Property: все replicas сходятся; permutation операций; reconnect со
старой версией; log corruption recovery; большие документы.

**Закрывает знания.** OT, CRDT, convergence, version vectors, event sourcing,
state compaction.

### 5. Feature flags и dynamic configuration platform

**Задача.** Безопасно менять поведение миллионов клиентов и сервисов без нового
деплоя.

**Архитектура.** Control plane хранит immutable версии правил, approvals и audit
log. Distribution service транслирует подписанную конфигурацию в regional relays.
SDK вычисляет правила локально и продолжает работать по last-known-good snapshot
при недоступности control plane. Изменение проходит validation, staged rollout и
автоматический rollback по метрикам.

**Почему так.** Флаг находится на request path, поэтому удалённый RPC для каждой
проверки неприемлем. Ошибка конфигурации может быть опаснее ошибки кода.

**Этапы.** CRUD + local SDK -> streaming updates -> percentage rollout -> approval
workflow -> metric-driven rollback и multi-region replication.

**Проверка.** Deterministic bucketing, stale config, malformed rule, mass rollout,
control-plane outage, backward compatibility SDK.

**Закрывает знания.** Control plane, local evaluation, rollout safety, audit,
configuration correctness.

## Уровень 2. Хранилища и data infrastructure

### 6. S3-подобное object storage

**Задача.** Хранить большие immutable objects с multipart upload, checksums,
versioning и lifecycle policies.

**Архитектура.** Metadata service хранит bucket/key/version и placement map.
Chunk servers сохраняют части объекта на дисках; replication или erasure coding
защищает данные. Upload сначала создаёт незавершённую сессию, затем chunks, затем
атомарно публикует manifest. Background workers выполняют repair, rebalance и
garbage collection.

**Почему так.** Большой blob нельзя проводить через metadata database. Отделение
metadata от data path позволяет независимо масштабировать маленькие согласованные
записи и большой последовательный I/O.

**Этапы.** Local filesystem API -> chunking/checksum -> replication -> multipart
and versioning -> erasure coding, repair и capacity rebalance.

**Проверка.** Bit rot injection, потеря диска/узла, interrupted upload, concurrent
overwrite, repair bandwidth limit, read-after-write semantics.

**Закрывает знания.** Storage layout, checksums, replication, erasure coding,
metadata consistency, background repair.

### 7. Распределённое key-value хранилище

**Задача.** Построить ограниченный аналог Dynamo/Cassandra или etcd и осознанно
выбрать модель consistency.

**Архитектура.** В AP-варианте consistent hashing распределяет ключи, replication
factor задаёт копии, quorum `R/W` управляет consistency, hinted handoff и repair
лечат временные расхождения. В CP-варианте каждый shard является Raft group с
leader, WAL и snapshots. Реализовывать обе модели в одном production API не
нужно; полезно сделать две маленькие версии и сравнить.

**Почему так.** Это прямой способ понять, что CAP и quorum означают в работающем
коде, а не на диаграмме.

**Этапы.** Single-node WAL -> replication -> membership/rebalance -> conflict or
consensus path -> compaction, snapshots и repair.

**Проверка.** Jepsen-подобные histories, process pause, packet loss, split brain,
disk corruption, read/write amplification.

**Закрывает знания.** WAL, quorum, consensus, membership, anti-entropy,
linearizability testing.

### 8. Поисковый движок

**Задача.** Индексировать документы, выполнять ranked full-text search, filters,
autocomplete и near-real-time updates.

**Архитектура.** Ingestion нормализует документы и строит immutable inverted-index
segments. Query coordinator рассылает запрос по shards, каждый shard вычисляет
top-K через BM25, coordinator merge-ит результаты. Deletes представлены tombstone
до segment merge. Replicas обслуживают чтение и принимают новые segments.

**Почему так.** Immutable segments дают дешёвые последовательные записи и
lock-free чтение; цена — background compaction и delayed visibility.

**Этапы.** Inverted index -> BM25 + filters -> immutable segments -> sharding and
replicas -> autocomplete, typo tolerance и vector hybrid search.

**Проверка.** Relevance golden set, index recovery, segment merge pressure, hot
query cache, p99 при одновременной индексации.

**Закрывает знания.** Information retrieval, inverted indexes, ranking, top-K
merge, compaction, cache locality.

### 9. Kafka-подобный distributed log

**Задача.** Durable ordered append log с partitions, consumer offsets, retention и
replication.

**Архитектура.** Broker хранит append-only segment files и sparse indexes. Partition
leader принимает append и реплицирует followers; high watermark определяет
committed data. Controller управляет metadata и leader election. Consumers сами
хранят offsets и читают batches через zero-copy-friendly path.

**Почему так.** Append-only disk I/O и batching позволяют получить throughput,
который невозможно достичь записью каждого события как отдельной случайной DB
операции.

**Этапы.** Single-node log -> segment/index/retention -> consumer groups ->
replication and failover -> controller quorum и rebalancing.

**Проверка.** Leader crash до/после acknowledgement, replica lag, unclean election,
slow consumer, retention race, throughput по batch size.

**Закрывает знания.** Logs, replication, batching, consumer coordination,
durability/latency trade-off.

### 10. Time-series database и metrics backend

**Задача.** Принимать высококардинальные метрики, хранить time series, выполнять
range queries, aggregation и retention.

**Архитектура.** Ingest nodes хэшируют series fingerprint по shards. Head block
держит свежие samples, WAL защищает от crash; immutable time blocks выгружаются в
object storage. Compactor объединяет blocks и применяет retention/downsampling.
Query frontend дробит диапазон, кеширует части и объединяет результаты.

**Почему так.** Недавние данные часто меняются, старые почти никогда. Разные
форматы для hot и cold path уменьшают стоимость и write amplification.

**Этапы.** Single-node WAL -> compressed chunks -> block storage -> distributed
ingestion/query -> compaction, downsampling и cardinality controls.

**Проверка.** WAL replay, out-of-order samples, cardinality explosion, compactor
crash, long range query, noisy tenant.

**Закрывает знания.** Columnar/time-series encoding, WAL, LSM-like compaction,
multi-tenancy, cardinality economics.

## Уровень 3. Platform engineering и DevOps

### 11. Внутренняя developer platform

**Задача.** Дать командам self-service создание сервиса, CI/CD, environment,
secrets, observability и ownership metadata.

**Архитектура.** Service catalog хранит декларативное описание компонента.
Templates генерируют только минимальный skeleton. Reconciler превращает желаемое
состояние в GitOps manifests/Terraform plans. Policy engine проверяет security и
cost guardrails. Portal показывает ownership, deploy history, SLO и runbooks.

**Почему так.** Платформа должна убирать повторяемую когнитивную нагрузку, а не
становиться вторым Kubernetes с собственным языком.

**Этапы.** Catalog -> golden path template -> GitOps deploy -> preview environment
-> policy, cost attribution и scorecards.

**Проверка.** Создание сервиса с нуля, rollback, drift reconciliation, broken
template, leaked resource cleanup, platform SLO.

**Закрывает знания.** Platform product thinking, reconciliation loops, GitOps,
policy as code, multi-tenancy.

### 12. Progressive delivery controller

**Задача.** Выполнять canary/blue-green deployments с автоматическим анализом
метрик и rollback.

**Архитектура.** Kubernetes controller наблюдает custom resource Rollout и
согласует Deployment, Service и routing weights. Analysis engine запрашивает
Prometheus, сравнивает canary с baseline и принимает решение. State machine
переживает restart controller благодаря статусу в API server.

**Почему так.** Деплой — длительный процесс с частичными отказами; reconciliation
loop надёжнее императивного shell-script.

**Этапы.** Blue-green -> weighted canary -> metric analysis -> pause/approval ->
multi-cluster rollout и failed-region isolation.

**Проверка.** Controller restart на каждом transition, stale metrics, deployment
failure, rollback race, concurrent spec update.

**Закрывает знания.** Kubernetes operators, state machines, eventual consistency,
safe rollout, SLO automation.

### 13. Multi-tenant compute scheduler

**Задача.** Распределять batch/ML workloads по cluster nodes с ресурсами, priority,
preemption, quotas и topology constraints.

**Архитектура.** Queue admission проверяет tenant quota. Scheduler фильтрует
недопустимые nodes, оценивает подходящие и резервирует ресурсы. Для gang workloads
используется all-or-nothing placement. Preemption освобождает capacity для более
важной задачи, а checkpointing уменьшает потерянную работу.

**Почему так.** CPU/memory bin packing уже NP-hard; GPU topology, fairness и
очереди делают задачу интересной без необходимости писать собственный runtime.

**Этапы.** Simple bin packing -> priorities/quotas -> preemption -> gang scheduling
-> topology-aware GPU placement и autoscaling.

**Проверка.** Fragmentation, starvation, scheduler restart, node loss, quota race,
utilization и queue wait time.

**Закрывает знания.** Scheduling algorithms, fairness, bin packing, preemption,
resource economics.

### 14. Observability platform

**Задача.** Единый ingest и поиск logs, metrics, traces для сотен команд с
retention, quotas и cost controls.

**Архитектура.** OpenTelemetry collectors выполняют receive/batch/sample/export.
Kafka отделяет ingest от storage. Metrics идут в TSDB, logs в indexed/chunk store,
traces в object storage с trace index. Query gateway применяет tenant auth,
federation и caching. Tail sampling сохраняет ошибки и редкие медленные traces.

**Почему так.** Три сигнала имеют разные access patterns; единая UI не означает
единое физическое хранилище.

**Этапы.** OTel pipeline -> multi-tenant auth -> durable buffering -> tail sampling
-> cross-signal correlation, budgets и chargeback.

**Проверка.** Telemetry storm во время инцидента, collector outage, dropped spans,
high-cardinality labels, query isolation, storage cost per tenant.

**Закрывает знания.** Telemetry pipelines, sampling, indexing, multi-tenancy,
operational cost.

### 15. Edge CDN и cache platform

**Задача.** Доставлять static/dynamic content с низкой latency, cache invalidation,
origin protection и региональной отказоустойчивостью.

**Архитектура.** Anycast/DNS направляет клиента в PoP. Edge cache применяет
cache-key policy, TTL, stale-while-revalidate и request collapsing. Regional shield
уменьшает нагрузку на origin. Purge service распространяет invalidation events;
WAF и rate limits защищают edge.

**Почему так.** Cache miss storm способен уничтожить origin; request collapsing и
shield часто важнее самого LRU.

**Этапы.** Reverse proxy cache -> conditional requests -> stale/revalidation ->
distributed purge -> regional shield, signed URLs и edge compute.

**Проверка.** Thundering herd, stale policy, purge delay, origin outage, range
requests, cache poisoning, hit ratio и egress cost.

**Закрывает знания.** HTTP caching, invalidation, edge routing, origin shielding,
security at edge.

## Уровень 4. Cybersecurity

### 16. Identity and access management platform

**Задача.** Аутентификация пользователей и workloads, OAuth2/OIDC, sessions,
RBAC/ABAC, key rotation и audit.

**Архитектура.** Identity service хранит principals и credentials; authorization
service вычисляет policy decisions отдельно от enforcement points. Token service
выдаёт короткоживущие signed tokens через KMS-backed keys и публикует JWKS.
Revocation/session risk хранится отдельно, audit log append-only.

**Почему так.** Authentication отвечает «кто», authorization — «можно ли»; их
смешивание создаёт трудно проверяемую границу доверия.

**Этапы.** Password + MFA -> OIDC authorization code + PKCE -> RBAC -> ABAC/policy
engine -> workload identity, rotation и risk-based auth.

**Проверка.** Token substitution, alg confusion, replay, key rotation overlap,
revocation latency, privilege escalation, tenant isolation.

**Закрывает знания.** OAuth/OIDC, cryptographic key lifecycle, policy evaluation,
zero trust, auditability.

### 17. Secrets management и envelope encryption

**Задача.** Хранить, выдавать и ротировать секреты приложений без появления
plaintext в Git, logs или control plane storage.

**Архитектура.** Root key остаётся в KMS/HSM. Data encryption keys шифруют payload,
а сами хранятся зашифрованными key-encryption key. Auth method связывает workload
identity с policy. Lease выдаёт короткоживущий secret; rotation/revocation работают
через versioned records и audit log.

**Почему так.** Envelope encryption позволяет ротировать master keys без повторного
шифрования всех данных и ограничивает blast radius.

**Этапы.** Encrypted KV -> KMS envelope -> workload auth/policies -> dynamic DB
credentials -> rotation, replication и break-glass process.

**Проверка.** Storage dump, expired lease, KMS outage, key rotation, audit tamper,
memory/log secret leakage.

**Закрывает знания.** KMS/HSM, envelope encryption, leases, secret zero problem,
operational security.

### 18. SIEM и detection pipeline

**Задача.** Принимать security events, нормализовать, коррелировать и создавать
alerts с понятным evidence trail.

**Архитектура.** Collectors отправляют события в durable log. Normalization layer
приводит schemas к общей модели. Stream processor выполняет windowed rules и
stateful correlation; enrichment добавляет asset/user context. Alerts проходят
dedup/grouping и попадают в case management. Raw events остаются immutable.

**Почему так.** Детектор без воспроизводимого сырого события и версии правила не
может быть расследован или улучшен.

**Этапы.** Ingest/search -> schema normalization -> stateless rules -> windowed
correlation -> enrichment, case workflow и replay/backtesting.

**Проверка.** Late/out-of-order events, duplicate alerts, rule hot reload, poison
event, detection latency, precision/recall на размеченном наборе.

**Закрывает знания.** Stream processing, event time, detection engineering,
forensics, false-positive economics.

### 19. Zero-trust service access proxy

**Задача.** Авторизовать каждый service-to-service запрос по workload identity,
policy и контексту без доверия к сети.

**Архитектура.** Workload получает короткоживущий certificate через attestation.
Sidecar или node proxy завершает mTLS, проверяет peer identity и запрашивает/кеширует
policy decision. Control plane распространяет roots, policies и revocation data.

**Почему так.** IP-адрес и нахождение внутри VPC не являются надёжной identity.
Короткие сертификаты уменьшают зависимость от мгновенной revocation.

**Этапы.** Local CA/mTLS -> workload attestation -> policy enforcement -> rotation
without downtime -> multi-cluster federation и emergency revocation.

**Проверка.** Stolen certificate, expired trust bundle, control-plane outage,
clock skew, policy rollback, confused deputy.

**Закрывает знания.** PKI, mTLS, attestation, policy distribution, trust domains.

## Уровень 5. Data, ML и AI systems

### 20. Streaming lakehouse pipeline

**Задача.** Обрабатывать CDC/events в near-real-time, поддерживать replay, schema
evolution, batch analytics и data quality.

**Архитектура.** CDC попадает в Kafka; stream jobs выполняют validation,
deduplication и enrichment. Object storage содержит columnar files и transaction
log table format. Catalog управляет schemas/partitions. Batch/interactive engines
читают один источник, а quality service публикует freshness/completeness metrics.

**Почему так.** Immutable raw zone позволяет переиграть pipeline после исправления
логики; попытка исправлять данные только «на лету» лишает систему recovery path.

**Этапы.** Batch files -> CDC ingest -> streaming transforms -> transactional table
format -> schema evolution, backfill orchestration и data contracts.

**Проверка.** Duplicate CDC, schema breaking change, late events, partial backfill,
small-files problem, reconciliation с source DB.

**Закрывает знания.** CDC, event time, lakehouse formats, data quality, lineage,
backfills.

### 21. Recommendation platform

**Задача.** Генерировать и ранжировать персональные рекомендации с online feedback
и контролируемыми экспериментами.

**Архитектура.** Events идут в offline warehouse и streaming features. Candidate
generation использует retrieval (collaborative/content/vector). Ranking service
получает online features из feature store и оценивает top-N model. Policy layer
добавляет diversity, freshness и safety. Exposure logs связывают показ с outcome.

**Почему так.** Один тяжёлый model, который ранжирует весь corpus, слишком дорог;
двухступенчатая retrieval/ranking архитектура сохраняет качество при ограниченной
latency.

**Этапы.** Popular baseline -> offline collaborative filtering -> candidate service
-> online ranker -> feature store, A/B tests, exploration и feedback loops.

**Проверка.** Recall@K/NDCG offline, online CTR/retention, feature freshness,
training-serving skew, cold start, bias и rollback model.

**Закрывает знания.** Retrieval/ranking, feature stores, experimentation,
feedback bias, online inference.

### 22. Real-time fraud detection

**Задача.** Оценивать транзакции за десятки миллисекунд, объединяя правила, ML и
связи между аккаунтами.

**Архитектура.** Decision service параллельно получает online features, rules score
и model score, затем policy возвращает allow/review/deny. Stream processor обновляет
velocity counters и graph features. Все решения, версии features/model/rules и
outcomes пишутся в audit dataset для расследования и обучения.

**Почему так.** ML без правил плохо закрывает новые атаки и compliance constraints;
правила без ML плохо обобщают. Decision trace обязателен для объяснимости.

**Этапы.** Rules engine -> streaming velocity features -> supervised model -> graph
signals -> champion/challenger, human review и drift monitoring.

**Проверка.** p99 latency, unavailable feature store, replay attack, delayed labels,
precision/recall по стоимости ошибок, adversarial feature manipulation.

**Закрывает знания.** Low-latency ML, streaming features, imbalanced learning,
explainability, adversarial thinking.

### 23. LLM inference gateway

**Задача.** Единая точка доступа к нескольким model providers/локальным моделям с
streaming, quotas, caching, safety и cost controls.

**Архитектура.** Gateway аутентифицирует tenant, нормализует request, считает token
budget и выбирает model по capability/cost/latency. Router применяет concurrency
limits и circuit breakers. Responses стримятся с cancellation. Semantic/exact cache
используется только там, где допустим reuse. Usage ledger хранит tokens, latency,
model version и стоимость.

**Почему так.** LLM workload ограничен дорогой model capacity, а не CPU gateway;
очереди, admission control и token-aware scheduling важнее обычного RPS limit.

**Этапы.** Provider proxy -> streaming/cancellation -> quotas/accounting -> fallback
routing -> batching, semantic cache и self-hosted inference pool.

**Проверка.** Disconnect mid-stream, provider 429/timeout, retry без двойного
billing, prompt size abuse, tenant isolation, time-to-first-token и cost/request.

**Закрывает знания.** Streaming protocols, model routing, GPU capacity economics,
AI safety boundaries, usage accounting.

### 24. Production RAG и knowledge platform

**Задача.** Давать ответы по корпоративным данным с permissions, citations,
freshness и измеримым качеством.

**Архитектура.** Connectors извлекают документы и ACL. Pipeline выполняет parsing,
dedup, chunking, embedding и versioned indexing. Query path проверяет identity,
фильтрует retrieval по ACL, делает hybrid lexical/vector search, reranking и
generation с citations. Evaluation service хранит golden questions и результаты.

**Почему так.** Vector database сама по себе не решает freshness, permissions,
document versions и hallucinations. Главная сложность production RAG находится в
data/permission pipeline и evals.

**Этапы.** Один curated corpus -> hybrid retrieval -> citations -> incremental
indexing -> ACL propagation, reranker, offline/online evals и feedback loop.

**Проверка.** Permission leakage, deleted document, stale index, prompt injection в
документе, retrieval recall, groundedness, answer abstention и latency/cost.

**Закрывает знания.** Retrieval, embeddings, ranking, data lineage, security for
AI, evaluation design.

## Рекомендуемая последовательность

Не нужно двигаться строго по номерам. Оптимальный путь после `gateway-mesh`:

1. **Rate limiting platform** — углубить distributed coordination и edge design.
2. **Distributed scheduler** — освоить leases, retries и state machines.
3. **Object storage** или **distributed KV** — понять storage internals.
4. **Progressive delivery controller** — показать platform/Kubernetes мышление.
5. **IAM** или **secrets manager** — закрыть security boundaries.
6. **Fraud detection**, **recommendations** или **RAG** — добавить ML production
   lifecycle, а не только обучение модели.

Это уже даёт портфолио из разных классов систем: transactional backend,
coordination, storage, platform, security и ML.

## Как выбрать проект под конкретный пробел

| Пробел | Лучшие проекты |
|---|---|
| Concurrency и distributed correctness | scheduler, KV, distributed log |
| Databases и storage internals | object storage, KV, search, TSDB |
| High-load backend | rate limiting, messaging, CDN |
| Kubernetes и DevOps | developer platform, delivery controller, scheduler |
| Security | IAM, secrets manager, zero-trust proxy, SIEM |
| Data engineering | lakehouse, SIEM, observability platform |
| ML production | recommendations, fraud detection |
| LLM/AI infrastructure | inference gateway, RAG platform |
| System design interview | rate limiting, scheduler, object storage, messaging |

## Что должно лежать в хорошем репозитории

Минимальный набор артефактов:

```text
README.md                  цель, статус, быстрый запуск
docs/ARCHITECTURE.md       компоненты, data flow, решения и альтернативы
docs/ADR/                  важные архитектурные решения
docs/SLO.md                SLI/SLO и capacity assumptions
docs/OPERATIONS.md         deploy, rollback, backup, recovery, incidents
docs/SECURITY.md           threat model и trust boundaries
deploy/                    локальный и production-like deployment
scripts/                   smoke, benchmark, failure injection
tests/                     unit, integration, contract, e2e
benchmarks/results/        воспроизводимые отчёты
```

Не добавляй папку или сервис только ради соответствия этому шаблону. Артефакт
появляется тогда, когда проекту действительно есть что в нём зафиксировать.

## Как сделать проект убедительным для интервью

На собеседовании ценится не количество технологий, а способность объяснить:

- исходные требования и расчёт capacity;
- почему выбранная архитектура достаточна сейчас;
- какую альтернативу ты сознательно не выбрал и почему;
- один реальный race/incident, который обнаружили тесты;
- benchmark до и после оптимизации;
- предел текущего решения и следующий шаг при росте.

Для каждого завершённого проекта подготовь десятиминутный рассказ: требования ->
архитектура -> главный инвариант -> основной компромисс -> отказ -> измеренный
результат. Такой рассказ намного ближе к работе и system design интервью в большой
компании, чем демонстрация списка фреймворков.

## Критерий завершения всей программы

Программа дала результат, если ты можешь без подсказок:

- оценить capacity и выбрать границы данных;
- объяснить consistency, ordering и delivery guarantees;
- спроектировать retry/idempotency/recovery без двойных side effects;
- построить SLO и доказать его нагрузочными тестами;
- провести threat modeling и закрыть главные trust boundaries;
- развернуть, обновить, откатить и восстановить систему;
- объяснить ML system как полный data/serving/evaluation lifecycle;
- честно назвать пределы архитектуры вместо заявления «она масштабируется».

Именно эти навыки, а не размер кода, приближают pet-проект к реальной инженерной
работе в Big Tech.
