# Event Collection/Analytics Pipeline

Python 이벤트 생성기가 주기적으로 가짜 이벤트를 생성하고 PostgreSQL에 저장합니다.
Grafana 대시보드와 알람이 자동 프로비저닝되어 `docker compose up --build` 한 번으로 전체 파이프라인이 실행됩니다.

## 목차

- [구성 요소](#구성-요소)
- [이벤트 설계 이유](#이벤트-설계-이유)
- [저장소 선택 이유](#저장소-선택-이유)
- [스키마](#스키마)
- [실행 방법](#실행-방법)
- [결과 시각화](#결과-시각화)
- [이벤트 생성 모드](#이벤트-생성-모드)
- [에러 생성 패턴](#에러-생성-패턴)
- [Kubernetes 배포](#kubernetes-배포)
- [알람 설정](#알람-설정)
- [구현하면서 고민한 점](#구현하면서-고민한-점)
- [AWS 아키텍처 설계](#aws-아키텍처-설계)

## 구성 요소

- `generator.py`: 이벤트 생성 및 DB insert (stream / backfill 모드 지원)
- `init.sql`: `event_logs` 테이블, 인덱스, 제약 초기화
- `docker-compose.yml`: PostgreSQL + generator + Grafana 통합 실행
- `queries.sql`: 집계/운영 분석 SQL 8종
- `grafana/provisioning/datasources/postgres.yml`: PostgreSQL 데이터소스 자동 등록
- `grafana/provisioning/dashboards/dashboard-provider.yml`: 대시보드 프로비저닝 provider
- `grafana/provisioning/dashboards/event-pipeline-dashboard.json`: 운영 대시보드 자동 생성
- `grafana/provisioning/alerting/error-rate-alert-rule.yml`: 에러율 알람 rule 자동 등록
- `.env.example`: 환경변수 템플릿

## 이벤트 설계 이유

이벤트 타입은 과제 배경에서 제시한 유저 행동을 기준으로 `page_view`, `click`, `purchase`, `error` 4가지로 설계했습니다. 특히 `error`는 단순 발생 여부만 기록할 경우 원인 영역 파악이 어렵기 때문에, `error_category`(인증/결제/네트워크/리소스), `error_code`, `error_subtype`을 함께 기록해 어느 부분에서 오류가 집중되는지 세부적으로 분석할 수 있도록 했습니다.

## 저장소 선택 이유

PostgreSQL을 선택했습니다. 이벤트 로그는 `user_id`, `event_type`, `event_time` 기준 집계가 자주 필요하고, 이벤트별 상세 정보는 가변적인 형태로 저장해야 합니다. PostgreSQL은 관계형 스키마 기반 집계에 강하고 `JSONB`를 함께 제공하므로, 필드 분리 저장(정형 분석)과 유연한 속성 저장(비정형 확장)을 한 저장소에서 처리할 수 있어 적합하다고 판단했습니다.

## 스키마

`event_logs` 테이블은 `id`(PK), `event_id`(UUID, 중복 방지), `user_id`, `event_type`(`click`/`purchase`/`error`/`page_view`), `event_time`(발생 시각), `ingested_at`(수집 시각), `attributes`(JSONB)로 구성됩니다.
`attributes`에는 이벤트 타입별 상세 정보가 담기며, `error` 타입의 경우 `error_category`, `error_code`, `error_subtype`, `severity`를 포함해 장애 원인을 세부적으로 추적할 수 있습니다.

## 실행 방법

### 0) 필요한 도구

| 도구 | 버전 | 설치 |
|---|---|---|
| Docker | 24 이상 | [docs.docker.com](https://docs.docker.com/get-docker/) |
| Docker Compose | v2 이상 | Docker Desktop에 포함 |

설치 확인:

```bash
docker --version
docker compose version
```

### 1) 환경변수 준비

```bash
cp .env.example .env
```

`.env`에서 비밀번호 변경 후 실행합니다.

### 2) 전체 스택 실행

```bash
docker compose up -d --build
```

서비스:

- `postgres-db`: `localhost:5432`
- `event-generator`: DB healthcheck 통과 후 자동 시작
- `grafana`: `http://localhost:3000` (계정: `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`)

### 3) 분석 쿼리 실행

분석 쿼리 목록:

**1. 시간대별 이벤트 추이 (1시간 버킷)**

```sql
SELECT
    DATE_TRUNC('hour', event_time) AS event_hour,
    event_type,
    COUNT(*) AS event_count
FROM event_logs
GROUP BY event_hour, event_type
ORDER BY event_hour DESC, event_type;
```

**2. 전체 에러율**

```sql
SELECT
    COUNT(*) AS total_events,
    COUNT(CASE WHEN event_type = 'error' THEN 1 END) AS error_events,
    ROUND(
        COUNT(CASE WHEN event_type = 'error' THEN 1 END)::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS error_rate_percentage
FROM event_logs;
```

**3. 최근 1시간 5분 버킷 에러율 추세**

```sql
SELECT
    TO_TIMESTAMP(FLOOR(EXTRACT(EPOCH FROM event_time) / 300) * 300) AS bucket_5m,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE event_type = 'error') AS error_events,
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'error')::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS error_rate_percentage
FROM event_logs
WHERE event_time >= NOW() - INTERVAL '1 hour'
GROUP BY bucket_5m
ORDER BY bucket_5m;
```

**4. 수집 지연 p50 / p95 / max**

```sql
SELECT
    ROUND(
        PERCENTILE_CONT(0.50) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_time))
        )::NUMERIC, 3
    ) AS latency_p50_seconds,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_time))
        )::NUMERIC, 3
    ) AS latency_p95_seconds,
    ROUND(
        MAX(EXTRACT(EPOCH FROM (ingested_at - event_time)))::NUMERIC, 3
    ) AS latency_max_seconds
FROM event_logs
WHERE ingested_at >= event_time;
```

**5. 최근 24시간 이벤트 타입 비중**

```sql
SELECT
    event_type,
    COUNT(*) AS event_count,
    ROUND(
        COUNT(*)::NUMERIC
        / NULLIF(SUM(COUNT(*)) OVER (), 0) * 100,
        2
    ) AS event_ratio_percentage
FROM event_logs
WHERE event_time >= NOW() - INTERVAL '24 hours'
GROUP BY event_type
ORDER BY event_count DESC;
```

**6. attributes 데이터 품질 비율**

```sql
SELECT
    COUNT(*) AS total_events,
    COUNT(*) FILTER (
        WHERE attributes IS NULL
           OR attributes = '{}'::jsonb
           OR jsonb_typeof(attributes) <> 'object'
    ) AS invalid_attributes_events,
    ROUND(
        COUNT(*) FILTER (
            WHERE attributes IS NULL
               OR attributes = '{}'::jsonb
               OR jsonb_typeof(attributes) <> 'object'
        )::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS invalid_attributes_ratio_percentage
FROM event_logs;
```

**7. 에러 카테고리별 발생 건수 및 비중**

```sql
SELECT
    COALESCE(attributes->>'error_category', 'unknown') AS error_category,
    COUNT(*) AS error_count,
    ROUND(
        COUNT(*)::NUMERIC
        / NULLIF(SUM(COUNT(*)) OVER (), 0) * 100,
        2
    ) AS category_ratio_percentage
FROM event_logs
WHERE event_type = 'error'
GROUP BY error_category
ORDER BY error_count DESC;
```

**8. 에러 세부 항목(error_code / error_subtype)별 건수**

```sql
SELECT
    COALESCE(attributes->>'error_category', 'unknown') AS error_category,
    COALESCE(attributes->>'error_code', 'unknown') AS error_code,
    COALESCE(attributes->>'error_subtype', 'unknown') AS error_subtype,
    COUNT(*) AS error_count
FROM event_logs
WHERE event_type = 'error'
GROUP BY error_category, error_code, error_subtype
ORDER BY error_count DESC, error_category, error_code;
```

## 결과 시각화

`docker compose up --build` 실행 후 Grafana 대시보드에서 아래와 같이 파이프라인 전체 현황을 확인할 수 있습니다.

![Grafana Dashboard](images/grafana-dashboard-sample.png)

| 패널 | 확인 내용 |
|---|---|
| **Event Volume by Type** | 시간대별 이벤트 타입(click / error / page_view / purchase) 건수 추이 |
| **Error Rate** | 전체 이벤트 대비 에러 비율 (예: 8.03%) |
| **5m Error Rate Trend** | 5분 버킷 단위 에러율 변화 — 버스트/피크 패턴 시각화 |
| **Ingestion Latency P95** | 이벤트 발생 시각 → DB 수집 시각 지연 p95 (예: 2ms) |
| **Event Type Ratio** | 이벤트 타입별 비중 테이블 |
| **Error Category Trend** | payment / resource / network 카테고리별 에러 추이 |
| **Error Detail Breakdown** | error_code / error_subtype 단위 세부 건수 테이블 |

## 이벤트 생성 모드

### stream (기본 - 실시간 생성)

```env
GENERATION_MODE=stream
EVENT_INTERVAL_SECONDS=0.1
```

### backfill (과거 데이터 빠른 적재 후 종료)

```env
GENERATION_MODE=backfill
BACKFILL_DAYS=7
BACKFILL_EVENTS_PER_DAY=80000
```

### backfill_then_stream (백필 후 실시간 전환)

```env
GENERATION_MODE=backfill_then_stream
BACKFILL_DAYS=7
BACKFILL_EVENTS_PER_DAY=80000
```

> Grafana에서 7일치 데이터를 보려면 시간 범위를 `Last 7 days`로 변경하세요.

## 에러 생성 패턴

| 환경변수 | 설명 | 기본값 |
|---|---|---|
| `ERROR_PROFILE` | `uniform` / `burst` / `time_window` / `hybrid` | `uniform` |
| `ERROR_RATE_BASE` | 기본 에러 발생 확률 | `0.08` |
| `ERROR_RATE_PEAK` | 피크 시간대 에러 확률 | `0.25` |
| `ERROR_PEAK_WINDOWS` | 피크 시간대 범위 (예: `09-11,20-22`) | `09-11,20-22` |
| `BURST_CHANCE` | 버스트 발생 확률 | `0.03` |
| `BURST_ERROR_RATE` | 버스트 중 에러 확률 | `0.40` |
| `ERROR_CATEGORY_WEIGHTS` | 카테고리별 가중치 (예: `auth:60,payment:25,network:10,resource:5`) | `auth:60,payment:25,network:10,resource:5` |

패턴 예시:

```env
# 랜덤 버스트
ERROR_PROFILE=burst
BURST_CHANCE=0.05
BURST_ERROR_RATE=0.40

# 시간대 집중
ERROR_PROFILE=time_window
ERROR_PEAK_WINDOWS=09-11,20-22
ERROR_RATE_PEAK=0.25

# 혼합형 (시간대 + 버스트)
ERROR_PROFILE=hybrid

# 특정 카테고리 집중 (auth 60%, payment 25%, network 10%, resource 5%)
ERROR_CATEGORY_WEIGHTS=auth:60,payment:25,network:10,resource:5
```

## Kubernetes 배포

`k8s/` 디렉토리에 Kubernetes 매니페스트가 포함되어 있습니다.

```
k8s/
├── postgres.yaml      # PostgreSQL 인프라 리소스
├── app.yaml           # 애플리케이션 리소스 (generator + Grafana)
├── generator.env      # generator ConfigMap 값
├── grafana.env        # Grafana ConfigMap 값
└── kustomization.yaml # configMapGenerator로 env 파일 → ConfigMap 자동 생성
```

### 사용된 Kubernetes 리소스와 역할

| 리소스 | 파일 | 역할 |
|---|---|---|
| `Namespace` | `postgres.yaml` | 이 파이프라인 전용 격리 공간(`event-pipeline`) 생성. 다른 워크로드와 리소스/네트워크 분리 |
| `Secret` | `postgres.yaml`, `app.yaml` | DB 비밀번호, Grafana 관리자 비밀번호 등 민감 정보를 base64로 저장. `ConfigMap`과 달리 접근 제어 및 암호화 적용 가능 |
| `PersistentVolumeClaim` | `postgres.yaml` | PostgreSQL 데이터를 Pod 재시작 후에도 유지하기 위한 영구 스토리지 요청. Pod가 삭제되어도 데이터 보존 |
| `ConfigMap` | `postgres.yaml`, `app.yaml` | 비밀번호를 제외한 환경변수(에러 프로파일, 생성 모드 등)를 외부에서 관리. `generator.env` / `grafana.env` 파일로 분리하여 관리 편의성 향상 |
| `Deployment` | `postgres.yaml`, `app.yaml` | Pod 선언 및 복제본 수 관리. liveness/readiness probe로 비정상 Pod 자동 재시작 |
| `Service` | `postgres.yaml`, `app.yaml` | Pod IP는 재시작 시 변경되므로, 고정된 DNS 이름으로 안정적인 내부 통신 제공. PostgreSQL은 ClusterIP(내부 전용), Grafana는 NodePort(외부 접근) |
| `initContainer` | `app.yaml` | generator와 Grafana가 시작하기 전에 PostgreSQL 준비 여부를 확인. DB가 준비되기 전에 앱이 실행되어 연결 실패하는 것을 방지 |

### 리소스를 이렇게 선택한 이유

**Secret vs ConfigMap 분리**
비밀번호처럼 노출되면 안 되는 값은 `Secret`으로, 에러율·생성 모드처럼 자유롭게 조정하는 값은 `ConfigMap`으로 분리했습니다. 역할이 다른 두 리소스를 혼용하지 않아 보안 정책 적용이 명확해집니다.

**PVC 사용 이유**
PostgreSQL을 `emptyDir`(임시 볼륨)로 구성하면 Pod 재시작 시 데이터가 모두 사라집니다. `PersistentVolumeClaim`으로 별도 스토리지를 요청하면 Pod 생명주기와 데이터 생명주기를 분리할 수 있습니다.

**initContainer로 의존성 처리**
Docker Compose의 `depends_on: condition: service_healthy`에 대응하는 k8s 방식이 initContainer입니다. `nc -z postgres-service 5432`로 TCP 연결이 가능해질 때까지 대기한 뒤 메인 컨테이너를 시작해 연결 실패를 방지합니다.

**Kustomize configMapGenerator**
ConfigMap의 `data` 항목을 YAML 안에 인라인으로 쓰면 설정 변경마다 `app.yaml`을 직접 수정해야 합니다. `kustomization.yaml`의 `configMapGenerator`로 `.env` 파일을 별도 관리하면, 설정 파일만 수정하고 `kubectl apply -k k8s/`를 실행하는 것으로 변경이 완료됩니다.

### 배포 명령어

```bash
# 배포 전 렌더링 확인
kubectl kustomize k8s/

# 전체 배포
kubectl apply -k k8s/

# 상태 확인
kubectl get all -n event-pipeline
```

## 알람 설정

`Alerting > Alert rules > High Error Rate`

- 에러율이 `ERROR_RATE_ALERT_THRESHOLD`(기본 `10`%)를 `ERROR_RATE_ALERT_FOR`(기본 `5m`) 동안 초과 시 알람

## 구현하면서 고민한 점

**이벤트 중복 처리**
이벤트 생성기가 재시작되거나 재시도할 경우 동일 이벤트가 두 번 저장될 수 있습니다. `event_id`(UUID)에 `UNIQUE` 제약을 걸고 insert 시 `ON CONFLICT DO NOTHING`을 적용해 멱등성을 보장했습니다.

**에러를 단순 카운트로만 쌓지 않은 이유**
`event_type = 'error'`로만 기록하면 "에러가 몇 건인지"는 알 수 있지만 "어느 부분에서 왜 터졌는지"는 알 수 없습니다. `attributes` JSONB에 `error_category`, `error_code`, `error_subtype`을 함께 저장해 카테고리별 집계와 세부 원인 추적을 동시에 할 수 있도록 했습니다.

**DB 연결 실패 대응**
컨테이너 기동 순서상 PostgreSQL이 완전히 준비되기 전에 generator가 연결을 시도할 수 있습니다. 지수 백오프(exponential backoff) + jitter 방식으로 재시도 간격을 늘려가며 연결을 시도하고, `healthcheck` / `initContainer`(k8s)로 준비 완료 후 앱이 시작되도록 이중으로 처리했습니다.

**실제와 유사한 에러 패턴 시뮬레이션**
균등하게 에러가 발생하는 것보다 특정 시간대(피크), 랜덤 버스트, 혼합형 등 실제 서비스에서 나타날 수 있는 패턴을 시뮬레이션하는 것이 모니터링 도구 검증에 더 의미 있다고 판단해 `ERROR_PROFILE` 옵션을 추가했습니다. 또한 `ERROR_CATEGORY_WEIGHTS`로 특정 카테고리에 에러가 집중되는 상황도 재현할 수 있게 했습니다.

**Grafana 설정 자동화**
대시보드와 알람 룰을 매번 UI에서 수동으로 만들면 재현성이 없습니다. provisioning 디렉토리에 JSON/YAML 파일로 정의해두면 컨테이너 기동 시 자동으로 등록되어 누구든 동일한 환경을 바로 확인할 수 있습니다.

## AWS 아키텍처 설계

현재 파이프라인을 AWS에서 운영한다면 아래와 같이 구성합니다.

![AWS Architecture](images/aws_structure.png)

### 선택한 AWS 서비스와 역할 차이

| 서비스 | 역할 |
|---|---|
| **Secrets Manager** | DB 비밀번호 등 민감 정보를 코드/이미지에 포함하지 않고 런타임에 안전하게 주입 |
| **Amazon ECS Fargate** | generator.py 컨테이너 실행. 서버 관리 없이 컨테이너를 실행하는 serverless 컨테이너 환경 |
| **Amazon RDS** | 관리형 PostgreSQL 저장소. 자동 백업, 멀티 AZ 페일오버로 데이터 내구성 보장 |
| **Amazon Managed Grafana** | 대시보드 및 알람. IAM 기반 인증으로 별도 계정 관리 없이 AWS 사용자 접근 제어 가능 |
| **Amazon CloudWatch** | ECS Fargate 컨테이너 로그 자동 수집 및 인프라 메트릭 모니터링 |

각 서비스는 역할이 명확히 분리됩니다. ECS Fargate는 **실행 환경**이고 RDS는 **영구 저장소**입니다. Fargate 컨테이너는 stateless하기 때문에 컨테이너가 재시작되면 내부 데이터가 사라집니다. 이벤트 로그처럼 유실되면 안 되는 데이터는 반드시 컨테이너 외부인 RDS에 분리 저장해야 합니다. Secrets Manager는 두 서비스를 연결하는 자격증명을 안전하게 전달하는 **접착제** 역할을 합니다.

### 설계에서 가장 고민한 부분

**Fargate에서 RDS로의 자격증명 전달 방식**
로컬에서는 `.env` 파일에 비밀번호를 직접 쓰지만, AWS에서는 이 방식을 그대로 쓰면 안 됩니다. Secrets Manager에 비밀번호를 저장하고 ECS Task Definition의 `secrets` 항목에서 환경변수로 런타임 주입하도록 설계했습니다. 이렇게 하면 코드 저장소나 컨테이너 이미지 어디에도 민감 정보가 포함되지 않습니다.

**CloudWatch와 Managed Grafana의 역할 중복 문제**
CloudWatch도 대시보드 기능을 제공하기 때문에 Grafana가 필요한지 고민했습니다. 그러나 CloudWatch 대시보드는 AWS 리소스 메트릭 중심이고, 이 파이프라인처럼 PostgreSQL 쿼리 결과를 직접 시각화하는 용도에는 Grafana가 더 적합합니다. CloudWatch는 인프라 로그/메트릭 수집에, Managed Grafana는 비즈니스 이벤트 분석에 각각 역할을 분리했습니다.
