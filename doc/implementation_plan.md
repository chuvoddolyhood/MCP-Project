# MCP System Architecture — Gateway + Server + Event Hub

## Tổng quan

Xây dựng hệ thống MCP (Model Context Protocol) gồm 3 microservices bằng Java, cho phép nhiều AI Agent truy vấn thông tin sự kiện từ Jira, GitLab, Grafana thông qua giao thức MCP chuẩn, với phân quyền và xác thực tập trung.

```mermaid
graph TB
    subgraph "AI Agents"
        A1["Agent Admin<br/>(Full Access)"]
        A2["Agent Dev<br/>(Dev Tools Only)"]
        A3["Agent Ops<br/>(Monitoring Only)"]
    end

    subgraph "MCP Gateway"
        GW["MCP Gateway<br/>(Agent Gateway)"]
        AUTH["Auth Module<br/>JWT + API Key"]
        RBAC["RBAC Engine<br/>Permission Filter"]
        ROUTER["MCP Router<br/>Tool Discovery"]
    end

    subgraph "MCP Server"
        MCP["MCP Server<br/>(Hybrid)"]
        TOOLS["MCP Tools"]
        RES["MCP Resources"]
    end

    subgraph "Event Hub"
        EH["Event Hub Server"]
        WH["Webhook Receiver"]
        POLL["Polling Scheduler"]
        KAFKA["Kafka Producer"]
        DB[(PostgreSQL)]
    end

    subgraph "External Sources"
        JIRA["Jira Cloud"]
        GL["GitLab"]
        GF["Grafana"]
    end

    A1 & A2 & A3 -->|"MCP Protocol<br/>Streamable HTTP"| GW
    GW --> AUTH --> RBAC --> ROUTER
    ROUTER -->|"Proxied MCP"| MCP
    MCP --> TOOLS & RES
    TOOLS -->|"REST API"| EH
    EH --> WH & POLL
    EH --> DB
    EH --> KAFKA
    JIRA -->|"Webhook"| WH
    GL -->|"Webhook"| WH
    GF -->|"Webhook"| WH
    JIRA -.->|"Polling"| POLL
    GL -.->|"Polling"| POLL
    GF -.->|"Polling"| POLL
```

---

## User Review Required

> [!IMPORTANT]
> **Technology Stack Decisions**: Hệ thống sử dụng Spring Boot 3.x + Spring AI MCP SDK. Nếu bạn muốn dùng core MCP Java SDK thuần (không Spring), cần thay đổi approach.

> [!WARNING]
> **Kafka Deployment**: Event Hub cần Kafka cluster. Bạn đã có Kafka cluster sẵn hay cần setup mới? Nếu chưa có, có thể dùng embedded Kafka hoặc Docker Compose cho dev environment.

> [!IMPORTANT]
> **Database**: Plan sử dụng PostgreSQL chung cho cả Event Hub metadata và event data. Bạn có muốn tách DB riêng cho event data (high-write) và metadata không?

---

## Open Questions

> [!IMPORTANT]
> **Q1 — Auth Provider**: Bạn muốn dùng auth provider nào cho AI Agent?
> - **Option A**: JWT tự phát (Gateway tự issue token cho mỗi Agent)
> - **Option B**: Keycloak / external IdP (OAuth 2.1)
> - **Option C**: API Key đơn giản (mỗi Agent có 1 API key)

> [!IMPORTANT]
> **Q2 — Deployment**: Bạn muốn deploy như thế nào?
> - **Option A**: Docker Compose (dev/staging)
> - **Option B**: Kubernetes
> - **Option C**: Cả hai (Compose cho dev, K8s cho prod)

> [!IMPORTANT]
> **Q3 — Event Hub Polling Interval**: Khoảng bao lâu polling 1 lần từ Jira/GitLab/Grafana?
> - 1 phút / 5 phút / 15 phút / configurable?

> [!IMPORTANT]
> **Q4 — MCP Transport**: Bạn muốn dùng transport nào cho MCP?
> - **Streamable HTTP** (recommended cho remote, modern) 
> - **SSE** (Server-Sent Events, legacy nhưng ổn định)

> [!IMPORTANT]
> **Q5 — Monorepo hay Multi-repo?**: 3 services nằm trong 1 repo hay tách riêng?

---

## Proposed Changes

Tạo mới toàn bộ project gồm 3 Spring Boot applications.

---

### Component 1: MCP Gateway (`mcp-gateway`)

**Vai trò**: Agent Gateway — điểm vào duy nhất cho tất cả AI Agent. Xử lý authentication, authorization, routing, và filtered tool discovery.

#### [NEW] Project Structure

```
mcp-gateway/
├── src/main/java/com/mcpsystem/gateway/
│   ├── McpGatewayApplication.java
│   ├── config/
│   │   ├── SecurityConfig.java              # Spring Security config
│   │   ├── McpGatewayConfig.java             # Gateway configuration
│   │   └── RouteConfig.java                  # MCP Server routing rules
│   ├── auth/
│   │   ├── model/
│   │   │   ├── AgentIdentity.java            # Agent info (id, name, role)
│   │   │   ├── AgentRole.java                # Enum: ADMIN, DEVELOPER, OPS, VIEWER
│   │   │   └── ToolPermission.java           # Tool-level permission
│   │   ├── service/
│   │   │   ├── AuthenticationService.java    # JWT/API Key validation
│   │   │   ├── AuthorizationService.java     # RBAC enforcement
│   │   │   └── AgentRegistryService.java     # Agent CRUD + role assignment
│   │   ├── filter/
│   │   │   ├── AuthFilter.java               # Extract & validate credentials
│   │   │   └── RateLimitFilter.java          # Per-agent rate limiting
│   │   └── repository/
│   │       ├── AgentRepository.java
│   │       └── PermissionRepository.java
│   ├── routing/
│   │   ├── McpProxyHandler.java              # Forward MCP requests to server
│   │   ├── ToolDiscoveryFilter.java          # Filter tools by agent role
│   │   └── SessionManager.java              # MCP session state
│   ├── audit/
│   │   ├── AuditLog.java                     # Audit log entity
│   │   ├── AuditLogService.java              # Log all MCP tool calls
│   │   └── AuditLogRepository.java
│   └── exception/
│       └── GlobalExceptionHandler.java
├── src/main/resources/
│   ├── application.yml
│   ├── db/migration/                          # Flyway migrations
│   │   └── V1__init_gateway_schema.sql
│   └── permissions-default.json               # Default RBAC matrix
├── pom.xml
└── Dockerfile
```

#### Key Design Decisions

**Authentication Flow:**
```mermaid
sequenceDiagram
    participant Agent as AI Agent
    participant GW as MCP Gateway
    participant Auth as Auth Module
    participant RBAC as RBAC Engine
    participant MCP as MCP Server

    Agent->>GW: MCP Request + JWT/API Key
    GW->>Auth: Validate credentials
    Auth-->>GW: AgentIdentity (id, role)
    
    alt tools/list request
        GW->>MCP: Forward tools/list
        MCP-->>GW: All available tools
        GW->>RBAC: Filter tools by agent role
        RBAC-->>GW: Permitted tools only
        GW-->>Agent: Filtered tool list
    else tools/call request
        GW->>RBAC: Check permission for tool
        alt Authorized
            GW->>MCP: Forward tool call
            MCP-->>GW: Tool result
            GW-->>Agent: Result
        else Unauthorized
            GW-->>Agent: 403 Forbidden
        end
    end
```

**RBAC Permission Matrix:**

| Tool Category | ADMIN | DEVELOPER | OPS | VIEWER |
|:---|:---:|:---:|:---:|:---:|
| `jira_*` (all Jira tools) | ✅ | ✅ | ❌ | ❌ |
| `gitlab_*` (all GitLab tools) | ✅ | ✅ | ❌ | ❌ |
| `grafana_*` (all Grafana tools) | ✅ | ❌ | ✅ | ❌ |
| `event_search` (cross-source search) | ✅ | ✅ | ✅ | ✅ |
| `event_stats` (statistics) | ✅ | ✅ | ✅ | ❌ |
| `admin_*` (system management) | ✅ | ❌ | ❌ | ❌ |

#### Gateway Database Schema (PostgreSQL)

```sql
-- Agent registry
CREATE TABLE agents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL UNIQUE,
    api_key_hash VARCHAR(512),          -- bcrypt hash of API key
    role VARCHAR(50) NOT NULL,           -- ADMIN, DEVELOPER, OPS, VIEWER
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Custom tool-level permissions (overrides role defaults)
CREATE TABLE agent_tool_permissions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_id UUID REFERENCES agents(id),
    tool_name VARCHAR(255) NOT NULL,
    allowed BOOLEAN NOT NULL,
    UNIQUE(agent_id, tool_name)
);

-- Audit log
CREATE TABLE audit_logs (
    id BIGSERIAL PRIMARY KEY,
    agent_id UUID REFERENCES agents(id),
    agent_name VARCHAR(255),
    tool_name VARCHAR(255),
    request_summary TEXT,
    response_status VARCHAR(50),        -- SUCCESS, DENIED, ERROR
    duration_ms INTEGER,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_audit_agent ON audit_logs(agent_id, created_at DESC);
CREATE INDEX idx_audit_tool ON audit_logs(tool_name, created_at DESC);
```

---

### Component 2: MCP Server (`mcp-server`)

**Vai trò**: Hybrid MCP Server — expose MCP tools/resources cho AI Agent thông qua Gateway, đồng thời orchestrate queries đến Event Hub.

#### [NEW] Project Structure

```
mcp-server/
├── src/main/java/com/mcpsystem/server/
│   ├── McpServerApplication.java
│   ├── config/
│   │   ├── McpServerConfig.java              # MCP SDK config
│   │   └── EventHubClientConfig.java         # RestClient config for Event Hub
│   ├── tools/
│   │   ├── jira/
│   │   │   ├── JiraQueryTool.java            # @Tool: query Jira events
│   │   │   ├── JiraTicketDetailTool.java     # @Tool: get ticket details
│   │   │   └── JiraSprintSummaryTool.java    # @Tool: sprint summary
│   │   ├── gitlab/
│   │   │   ├── GitLabCommitsTool.java        # @Tool: query commits
│   │   │   ├── GitLabMergeRequestTool.java   # @Tool: query MRs
│   │   │   └── GitLabPipelineTool.java       # @Tool: pipeline status
│   │   ├── grafana/
│   │   │   ├── GrafanaAlertsTool.java        # @Tool: query alerts
│   │   │   └── GrafanaMetricsTool.java       # @Tool: query metrics events
│   │   └── common/
│   │       ├── EventSearchTool.java          # @Tool: cross-source event search
│   │       ├── EventStatsTool.java           # @Tool: event statistics
│   │       └── SystemInfoTool.java           # @Tool: system health info
│   ├── resources/
│   │   ├── EventTimelineResource.java        # @Resource: event timeline
│   │   └── SourceStatusResource.java         # @Resource: source health status
│   ├── client/
│   │   ├── EventHubClient.java               # REST client to Event Hub
│   │   └── dto/                              # DTOs for Event Hub responses
│   │       ├── EventDto.java
│   │       ├── EventSearchRequest.java
│   │       └── EventSearchResponse.java
│   └── orchestration/
│       └── QueryOrchestrator.java            # Complex multi-source queries
├── src/main/resources/
│   ├── application.yml
├── pom.xml
└── Dockerfile
```

#### MCP Tools Definition

Mỗi tool sử dụng Spring AI MCP annotation-based approach:

```java
// Ví dụ: JiraQueryTool.java
@Service
public class JiraQueryTool {

    @Tool(description = "Search Jira issues/tickets by filters. " +
          "Supports filtering by project, status, assignee, date range. " +
          "Returns normalized event data with issue key, summary, status.")
    public List<JiraEventDto> searchJiraIssues(
        @Param(description = "Jira project key, e.g. 'PROJ'") String projectKey,
        @Param(description = "Issue status: OPEN, IN_PROGRESS, DONE, CLOSED") String status,
        @Param(description = "Assignee username") String assignee,
        @Param(description = "Start date (ISO 8601)") String fromDate,
        @Param(description = "End date (ISO 8601)") String toDate,
        @Param(description = "Max results (default 50)") Integer limit
    ) {
        return eventHubClient.searchJiraEvents(projectKey, status, assignee, fromDate, toDate, limit);
    }
}
```

**Danh sách MCP Tools đầy đủ:**

| Tool Name | Description | Input Parameters |
|:---|:---|:---|
| `search_jira_issues` | Tìm kiếm Jira issues theo filters | projectKey, status, assignee, dateRange, limit |
| `get_jira_ticket` | Lấy chi tiết 1 Jira ticket | issueKey |
| `get_sprint_summary` | Tổng hợp sprint hiện tại | projectKey, sprintName |
| `search_gitlab_commits` | Tìm commits theo filters | projectId, branch, author, dateRange |
| `search_gitlab_merge_requests` | Tìm MRs theo filters | projectId, state, author, dateRange |
| `get_gitlab_pipeline_status` | Xem trạng thái pipeline | projectId, pipelineId |
| `search_grafana_alerts` | Tìm alerts theo filters | status, severity, dateRange |
| `get_grafana_alert_detail` | Chi tiết 1 alert | alertId |
| `search_events` | Tìm sự kiện cross-source | source, eventType, keyword, dateRange |
| `get_event_stats` | Thống kê sự kiện | source, groupBy, dateRange |

---

### Component 3: Event Hub (`event-hub`)

**Vai trò**: Server trung tâm nhận và lưu trữ sự kiện từ Jira, GitLab, Grafana. Cung cấp REST API cho MCP Server truy vấn. Publish events ra Kafka cho 3rd party consumers.

#### [NEW] Project Structure

```
event-hub/
├── src/main/java/com/mcpsystem/eventhub/
│   ├── EventHubApplication.java
│   ├── config/
│   │   ├── KafkaConfig.java                  # Kafka producer config
│   │   ├── SchedulerConfig.java              # Polling scheduler config
│   │   ├── WebhookSecurityConfig.java        # Webhook signature verification
│   │   └── JpaConfig.java
│   ├── webhook/
│   │   ├── controller/
│   │   │   ├── JiraWebhookController.java    # POST /webhooks/jira
│   │   │   ├── GitLabWebhookController.java  # POST /webhooks/gitlab
│   │   │   └── GrafanaWebhookController.java # POST /webhooks/grafana
│   │   ├── handler/
│   │   │   ├── JiraEventHandler.java         # Parse & normalize Jira events
│   │   │   ├── GitLabEventHandler.java       # Parse & normalize GitLab events
│   │   │   └── GrafanaEventHandler.java      # Parse & normalize Grafana events
│   │   └── security/
│   │       ├── WebhookSignatureVerifier.java  # HMAC verification
│   │       └── WebhookAuthFilter.java
│   ├── polling/
│   │   ├── JiraPollingService.java           # Schedule: poll Jira REST API
│   │   ├── GitLabPollingService.java         # Schedule: poll GitLab REST API
│   │   ├── GrafanaPollingService.java        # Schedule: poll Grafana API
│   │   └── PollingStateManager.java          # Track last-polled timestamps
│   ├── model/
│   │   ├── entity/
│   │   │   ├── Event.java                    # Core event entity
│   │   │   ├── JiraEvent.java                # Jira-specific normalized fields
│   │   │   ├── GitLabEvent.java              # GitLab-specific normalized fields
│   │   │   ├── GrafanaEvent.java             # Grafana-specific normalized fields
│   │   │   └── PollingState.java             # Polling checkpoint
│   │   ├── enums/
│   │   │   ├── EventSource.java              # JIRA, GITLAB, GRAFANA
│   │   │   └── EventType.java               # Enum per source event types
│   │   └── dto/
│   │       ├── EventSearchRequest.java
│   │       ├── EventSearchResponse.java
│   │       └── EventStatsResponse.java
│   ├── repository/
│   │   ├── EventRepository.java
│   │   ├── JiraEventRepository.java
│   │   ├── GitLabEventRepository.java
│   │   ├── GrafanaEventRepository.java
│   │   └── PollingStateRepository.java
│   ├── service/
│   │   ├── EventIngestionService.java        # Unified event ingestion pipeline
│   │   ├── EventQueryService.java            # Query & search logic
│   │   ├── EventStatsService.java            # Aggregation & stats
│   │   └── KafkaPublisherService.java        # Publish to Kafka topics
│   ├── api/
│   │   └── controller/
│   │       ├── EventQueryController.java     # REST API for MCP Server
│   │       └── EventStatsController.java     # Stats endpoints
│   └── exception/
│       └── GlobalExceptionHandler.java
├── src/main/resources/
│   ├── application.yml
│   ├── db/migration/
│   │   ├── V1__init_event_schema.sql
│   │   ├── V2__init_jira_events.sql
│   │   ├── V3__init_gitlab_events.sql
│   │   ├── V4__init_grafana_events.sql
│   │   └── V5__init_polling_state.sql
├── pom.xml
└── Dockerfile
```

#### Event Hub Database Schema (PostgreSQL)

**Core Events Table** — Normalized chung cho mọi nguồn:

```sql
-- Core event table (normalized)
CREATE TABLE events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    
    -- Source identification
    source VARCHAR(20) NOT NULL,             -- JIRA, GITLAB, GRAFANA
    event_type VARCHAR(100) NOT NULL,        -- jira:issue_created, push, alert_firing, etc.
    external_id VARCHAR(500),                -- ID from source system
    
    -- Common normalized fields
    title VARCHAR(1000),
    description TEXT,
    status VARCHAR(100),
    severity VARCHAR(50),                    -- CRITICAL, HIGH, MEDIUM, LOW, INFO
    actor_name VARCHAR(255),                 -- Who triggered the event
    actor_email VARCHAR(255),
    project_key VARCHAR(255),                -- Jira project / GitLab project / Grafana folder
    
    -- Timestamps
    event_timestamp TIMESTAMPTZ NOT NULL,    -- When event occurred in source
    received_at TIMESTAMPTZ DEFAULT NOW(),   -- When Event Hub received it
    
    -- Ingestion metadata
    ingestion_method VARCHAR(20) NOT NULL,   -- WEBHOOK, POLLING
    
    -- Raw data snapshot (Option B)
    raw_data JSONB NOT NULL,                 -- Full original payload
    
    -- Indexing
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Performance indexes
CREATE INDEX idx_events_source ON events(source, event_timestamp DESC);
CREATE INDEX idx_events_type ON events(event_type, event_timestamp DESC);
CREATE INDEX idx_events_project ON events(project_key, event_timestamp DESC);
CREATE INDEX idx_events_actor ON events(actor_name, event_timestamp DESC);
CREATE INDEX idx_events_severity ON events(severity) WHERE severity IS NOT NULL;
CREATE INDEX idx_events_external ON events(source, external_id);
CREATE INDEX idx_events_raw_data ON events USING GIN(raw_data);  -- JSONB full-text search
```

**Jira Events Table** — Normalized Jira-specific fields:

```sql
CREATE TABLE jira_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID REFERENCES events(id) ON DELETE CASCADE,
    
    -- Jira-specific normalized fields
    issue_key VARCHAR(50) NOT NULL,          -- e.g. PROJ-123
    issue_type VARCHAR(100),                 -- Bug, Story, Task, Epic
    issue_status VARCHAR(100),               -- To Do, In Progress, Done
    issue_priority VARCHAR(50),              -- Highest, High, Medium, Low, Lowest
    assignee VARCHAR(255),
    reporter VARCHAR(255),
    sprint_name VARCHAR(255),
    sprint_id BIGINT,
    labels TEXT[],                            -- Array of labels
    components TEXT[],                        -- Array of components
    story_points DECIMAL,
    
    -- Change tracking (for issue_updated events)
    changed_field VARCHAR(255),
    changed_from TEXT,
    changed_to TEXT,
    
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_jira_issue_key ON jira_events(issue_key);
CREATE INDEX idx_jira_status ON jira_events(issue_status);
CREATE INDEX idx_jira_assignee ON jira_events(assignee);
CREATE INDEX idx_jira_sprint ON jira_events(sprint_name);
```

**GitLab Events Table** — Normalized GitLab-specific fields:

```sql
CREATE TABLE gitlab_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID REFERENCES events(id) ON DELETE CASCADE,
    
    -- GitLab-specific normalized fields
    gitlab_project_id BIGINT,
    gitlab_project_name VARCHAR(500),
    event_category VARCHAR(50),              -- PUSH, MERGE_REQUEST, PIPELINE, TAG, COMMENT
    
    -- Push events
    branch VARCHAR(500),
    commit_count INTEGER,
    commit_sha VARCHAR(40),                  -- Latest commit SHA
    commit_message TEXT,
    
    -- Merge Request events
    mr_iid BIGINT,
    mr_title VARCHAR(1000),
    mr_state VARCHAR(50),                    -- opened, closed, merged
    mr_source_branch VARCHAR(500),
    mr_target_branch VARCHAR(500),
    mr_author VARCHAR(255),
    
    -- Pipeline events
    pipeline_id BIGINT,
    pipeline_status VARCHAR(50),             -- pending, running, success, failed
    pipeline_duration_seconds INTEGER,
    
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_gitlab_project ON gitlab_events(gitlab_project_id);
CREATE INDEX idx_gitlab_category ON gitlab_events(event_category);
CREATE INDEX idx_gitlab_branch ON gitlab_events(branch);
CREATE INDEX idx_gitlab_mr_iid ON gitlab_events(mr_iid);
CREATE INDEX idx_gitlab_pipeline ON gitlab_events(pipeline_id);
```

**Grafana Events Table** — Normalized Grafana-specific fields:

```sql
CREATE TABLE grafana_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID REFERENCES events(id) ON DELETE CASCADE,
    
    -- Grafana-specific normalized fields
    alert_name VARCHAR(500),
    alert_status VARCHAR(50),                -- firing, resolved
    alert_severity VARCHAR(50),              -- critical, warning, info
    rule_name VARCHAR(500),
    rule_uid VARCHAR(255),
    dashboard_name VARCHAR(500),
    dashboard_uid VARCHAR(255),
    panel_id INTEGER,
    
    -- Alert values
    alert_value TEXT,
    alert_labels JSONB,                      -- Key-value labels from alert
    alert_annotations JSONB,                 -- Annotations (summary, description)
    
    -- Timing
    starts_at TIMESTAMPTZ,
    ends_at TIMESTAMPTZ,
    
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_grafana_alert ON grafana_events(alert_name);
CREATE INDEX idx_grafana_status ON grafana_events(alert_status);
CREATE INDEX idx_grafana_severity ON grafana_events(alert_severity);
CREATE INDEX idx_grafana_dashboard ON grafana_events(dashboard_uid);
```

**Polling State Table:**

```sql
CREATE TABLE polling_states (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source VARCHAR(20) NOT NULL UNIQUE,      -- JIRA, GITLAB, GRAFANA
    last_polled_at TIMESTAMPTZ,
    last_event_timestamp TIMESTAMPTZ,        -- Cursor for incremental polling
    cursor_value TEXT,                        -- Source-specific cursor (e.g., JQL startAt)
    status VARCHAR(50) DEFAULT 'ACTIVE',
    error_message TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);
```

#### Event Ingestion Pipeline

```mermaid
flowchart LR
    subgraph "Ingestion"
        W["Webhook<br/>Controller"]
        P["Polling<br/>Scheduler"]
    end

    subgraph "Processing"
        H["Event Handler<br/>(per source)"]
        N["Normalizer"]
        V["Validator"]
    end

    subgraph "Storage"
        DB["PostgreSQL"]
        K["Kafka"]
    end

    W --> H
    P --> H
    H --> N --> V
    V --> DB
    V --> K
```

**Webhook Endpoints:**

| Endpoint | Source | Verification |
|:---|:---|:---|
| `POST /webhooks/jira` | Jira Cloud | `X-Hub-Signature` (HMAC-SHA256) |
| `POST /webhooks/gitlab` | GitLab | `X-Gitlab-Token` header |
| `POST /webhooks/grafana` | Grafana | Custom token in header |

**Polling Schedule:**

| Source | API | Strategy | Default Interval |
|:---|:---|:---|:---|
| Jira | REST API v3 (`/rest/api/3/search`) | JQL with `updated >= lastPolledAt` | Configurable (5 min) |
| GitLab | REST API v4 (`/api/v4/events`) | `after` parameter pagination | Configurable (5 min) |
| Grafana | HTTP API (`/api/alerts`) | Time-range filter | Configurable (5 min) |

**Kafka Topics:**

| Topic | Data | Consumers |
|:---|:---|:---|
| `events.jira` | Normalized Jira events | 3rd party |
| `events.gitlab` | Normalized GitLab events | 3rd party |
| `events.grafana` | Normalized Grafana events | 3rd party |
| `events.all` | All events (unified format) | 3rd party |

#### Event Hub REST API (for MCP Server)

```
# Query endpoints
GET  /api/v1/events                        # Search events with filters
GET  /api/v1/events/{id}                   # Get event by ID
GET  /api/v1/events/stats                  # Event statistics

# Jira-specific
GET  /api/v1/jira/issues                   # Search Jira issues
GET  /api/v1/jira/issues/{issueKey}        # Get specific issue events
GET  /api/v1/jira/sprints/{projectKey}     # Sprint summary

# GitLab-specific
GET  /api/v1/gitlab/commits                # Search commits
GET  /api/v1/gitlab/merge-requests         # Search MRs
GET  /api/v1/gitlab/pipelines              # Pipeline status

# Grafana-specific
GET  /api/v1/grafana/alerts                # Search alerts
GET  /api/v1/grafana/alerts/{alertId}      # Alert detail
```

---

### Component 4: Shared Libraries (`mcp-common`)

#### [NEW] Shared module

```
mcp-common/
├── src/main/java/com/mcpsystem/common/
│   ├── dto/
│   │   ├── ApiResponse.java                  # Standard API response wrapper
│   │   ├── PagedResponse.java                # Pagination wrapper
│   │   └── ErrorResponse.java
│   ├── enums/
│   │   ├── EventSource.java
│   │   └── EventType.java
│   └── util/
│       ├── DateTimeUtils.java
│       └── JsonUtils.java
└── pom.xml
```

---

### Component 5: Infrastructure (`infra/`)

#### [NEW] Docker Compose + Configuration

```
infra/
├── docker-compose.yml                        # All services + Postgres + Kafka
├── docker-compose.dev.yml                    # Dev overrides
├── postgres/
│   └── init.sql                              # Initial DB setup
├── kafka/
│   └── topics.sh                             # Auto-create Kafka topics
└── .env.example
```

**Docker Compose Overview:**

```yaml
services:
  # Infrastructure
  postgres:
    image: postgres:16
    ports: ["5432:5432"]
    volumes: [postgres_data:/var/lib/postgresql/data]
    environment:
      POSTGRES_DB: mcpsystem
      POSTGRES_USER: mcp
      POSTGRES_PASSWORD: ${DB_PASSWORD}

  kafka:
    image: confluentinc/cp-kafka:7.6.0
    ports: ["9092:9092"]
    depends_on: [zookeeper]

  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    ports: ["2181:2181"]

  # Application Services
  event-hub:
    build: ../event-hub
    ports: ["8081:8081"]
    depends_on: [postgres, kafka]
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/mcpsystem
      SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092

  mcp-server:
    build: ../mcp-server
    ports: ["8082:8082"]
    depends_on: [event-hub]
    environment:
      EVENT_HUB_URL: http://event-hub:8081

  mcp-gateway:
    build: ../mcp-gateway
    ports: ["8080:8080"]
    depends_on: [mcp-server, postgres]
    environment:
      MCP_SERVER_URL: http://mcp-server:8082
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/mcpsystem
```

---

## Technology Stack Summary

| Component | Technology | Version |
|:---|:---|:---|
| Language | Java | 21 (LTS) |
| Framework | Spring Boot | 3.3.x |
| MCP SDK | Spring AI MCP | Latest stable |
| Database | PostgreSQL | 16 |
| DB Migration | Flyway | 10.x |
| Message Queue | Apache Kafka | 3.7.x (Confluent 7.6) |
| Build Tool | Maven | 3.9.x |
| Container | Docker + Docker Compose | Latest |
| API Client | Spring WebClient (WebFlux) | — |
| Auth | Spring Security + JWT (jjwt) | — |
| JSON | Jackson | — |
| Testing | JUnit 5 + Testcontainers | — |

---

## Verification Plan

### Automated Tests

```bash
# Unit tests cho mỗi module
mvn test -pl mcp-common
mvn test -pl event-hub
mvn test -pl mcp-server
mvn test -pl mcp-gateway

# Integration tests với Testcontainers (Postgres + Kafka)
mvn verify -pl event-hub -Pintegration-test
mvn verify -pl mcp-gateway -Pintegration-test

# Full system test
docker-compose -f infra/docker-compose.yml up -d
mvn verify -pl integration-tests
```

### Manual Verification

1. **Webhook Test**: Gửi sample Jira/GitLab/Grafana webhook payload → verify data stored correctly
2. **MCP Tool Test**: Dùng MCP client (hoặc Claude Desktop) kết nối Gateway → call tools → verify responses
3. **RBAC Test**: Tạo agents với roles khác nhau → verify filtered tool discovery
4. **Kafka Test**: Verify events published to correct Kafka topics
5. **Polling Test**: Verify scheduled polling fetches and stores data correctly

---

## Implementation Phases

### Phase 1: Foundation (Week 1-2)
- [ ] Setup Maven multi-module project structure
- [ ] `mcp-common` shared library
- [ ] `event-hub` — Database schema + Flyway migrations
- [ ] `event-hub` — Webhook controllers (Jira, GitLab, Grafana)
- [ ] `event-hub` — Event ingestion pipeline + normalization
- [ ] `event-hub` — REST API for querying events
- [ ] Docker Compose for local dev

### Phase 2: MCP Server (Week 3)
- [ ] `mcp-server` — Spring AI MCP server setup
- [ ] `mcp-server` — All MCP tools implementation
- [ ] `mcp-server` — Event Hub REST client
- [ ] `mcp-server` — MCP resources
- [ ] Test MCP tools with MCP Inspector

### Phase 3: MCP Gateway (Week 4)
- [ ] `mcp-gateway` — Auth module (JWT/API Key)
- [ ] `mcp-gateway` — RBAC engine + permission matrix
- [ ] `mcp-gateway` — MCP proxy + tool filtering
- [ ] `mcp-gateway` — Audit logging
- [ ] `mcp-gateway` — Rate limiting

### Phase 4: Event Hub Advanced (Week 5)
- [ ] `event-hub` — Polling services (Jira, GitLab, Grafana)
- [ ] `event-hub` — Kafka producer integration
- [ ] `event-hub` — Deduplication logic (webhook + polling overlap)

### Phase 5: Testing & Polish (Week 6)
- [ ] Integration tests with Testcontainers
- [ ] End-to-end system tests
- [ ] Documentation
- [ ] Performance testing (~100 Jira tickets/day scale)
