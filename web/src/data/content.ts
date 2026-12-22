import type { ScenarioId } from '../lib/simulator';

export type Lang = 'zh' | 'en';

export interface ScenarioCopy {
  id: ScenarioId;
  shortLabel: string;
  title: string;
  toolSig: string;
  riskLabel: 'READ' | 'MUTATION' | 'DESTRUCTIVE';
}

export interface ArchLayer {
  id: 'runtime' | 'policy' | 'ledger' | 'artifacts' | 'evidence';
  num: string;
  title: string;
  subtitle: string;
  points: string[];
  snippet: string;
}

export interface CodeTab {
  id: 'quickstart' | 'idempotency' | 'artifacts' | 'bridges' | 'cli';
  label: string;
  filename: string;
  code: string;
}

export interface SiteContent {
  nav: {
    simulator: string;
    architecture: string;
    code: string;
    boundaries: string;
    github: string;
    themeAria: string;
  };
  hero: {
    meta: string;
    headlineLine1: string;
    headlineLine2: string;
    subheadline: string;
    ctaPrimary: string;
    ctaSecondary: string;
    copied: string;
    copy: string;
    telemetry: Array<{ label: string; value: string }>;
  };
  simulator: {
    index: string;
    title: string;
    modeUngoverned: string;
    modeGoverned: string;
    runButton: string;
    retryButton: string;
    approveButton: string;
    denyButton: string;
    reconcileButton: string;
    metrics: {
      visibleBytes: string;
      rawBytes: string;
      sideEffects: string;
    };
    outputTitle: string;
    evidenceTitle: string;
    clearChain: string;
    scenarios: ScenarioCopy[];
  };
  architecture: {
    index: string;
    title: string;
    layers: ArchLayer[];
  };
  workbench: {
    index: string;
    title: string;
    copy: string;
    copied: string;
    tabs: CodeTab[];
  };
  boundaries: {
    index: string;
    title: string;
    specs: Array<{ value: string; unit?: string; label: string }>;
    honestyHeading: string;
    honestyItems: Array<{ title: string; body: string }>;
    footerLinks: {
      repo: string;
      pypi: string;
      issues: string;
      license: string;
    };
  };
}

export const SITE_CONTENT: Record<Lang, SiteContent> = {
  zh: {
    nav: {
      simulator: '边界演练',
      architecture: '双平面架构',
      code: '代码接入',
      boundaries: '工程边界',
      github: 'GitHub',
      themeAria: '切换深色与浅色模式',
    },
    hero: {
      meta: 'v1.5.6 · Python 3.10+ · Pydantic v2 唯一核心依赖',
      headlineLine1: '为 AI Agent 工具边界',
      headlineLine2: '装上可验证的治理透镜',
      subheadline:
        '不替换现有 Agent 框架，单装饰器接入字节预算、幂等账本、持久审批与 SHA-256 证据',
      ctaPrimary: '交互式边界演练',
      ctaSecondary: '查看代码接入',
      copied: '已复制',
      copy: '复制',
      telemetry: [
        { label: '输出上限', value: '1,000 B UTF-8' },
        { label: '幂等策略', value: 'AUTO_HASH / REQUIRED' },
        { label: '写超时状态', value: 'UNCERTAIN 隔离' },
        { label: '证据格式', value: 'JSONL · SHA-256' },
      ],
    },
    simulator: {
      index: '边界演练',
      title: '同一条工具调用，治理前后对比',
      modeUngoverned: '未治理',
      modeGoverned: 'ActionLens',
      runButton: '执行调用',
      retryButton: '模拟模型重试',
      approveButton: '批准并恢复',
      denyButton: '拒绝审批单',
      reconcileButton: '核验回执结案',
      metrics: {
        visibleBytes: '模型可见',
        rawBytes: '原始载荷',
        sideEffects: '外部副作用',
      },
      outputTitle: 'StructuredToolOutput',
      evidenceTitle: 'SHA-256 轨迹链 (JSONL)',
      clearChain: '重置',
      scenarios: [
        {
          id: 'budget',
          shortLabel: '输出预算',
          title: 'UTF-8 字节截断与 Artifact 落盘',
          toolSig: '@lens.tool(max_bytes=1000)',
          riskLabel: 'READ',
        },
        {
          id: 'idempotency',
          shortLabel: '幂等重放',
          title: 'AUTO_HASH 忽略易变参数防重入',
          toolSig: 'IdempotencyPolicy.AUTO_HASH',
          riskLabel: 'MUTATION',
        },
        {
          id: 'approval',
          shortLabel: '持久审批',
          title: '高危调用原子挂起与跨进程恢复',
          toolSig: 'risk=ToolRisk.DESTRUCTIVE',
          riskLabel: 'DESTRUCTIVE',
        },
        {
          id: 'uncertain',
          shortLabel: '超时隔离',
          title: '同步超时落盘 UNCERTAIN 阻止盲目重试',
          toolSig: 'timeout_s=5.0 · Fencing Token',
          riskLabel: 'MUTATION',
        },
      ],
    },
    architecture: {
      index: '双平面架构',
      title: '贴合工具边界，不绑架宿主框架',
      layers: [
        {
          id: 'runtime',
          num: '01',
          title: '宿主运行时接入',
          subtitle: 'LangGraph · PydanticAI · OpenAI Agents SDK · MCP Proxy · Temporal',
          points: [
            '核心仅依赖 Pydantic v2，Postgres / MCP / LangGraph 按需安装',
            'OpenTelemetry GenAI 映射，绝不向 Span 泄漏原始提示词与敏感参数',
          ],
          snippet:
            '@lens.tool(max_bytes=1000)\ndef fetch_docs(url: str) -> str:\n    return http_get(url)',
        },
        {
          id: 'policy',
          num: '02',
          title: '策略与持久化审批',
          subtitle: 'READ · MUTATION · DESTRUCTIVE · Expiring Tickets',
          points: [
            '审批单、账本与 Transactional Outbox 在同一数据库事务中原子提交',
            '通过显式 ToolCallContext 跨 Worker 恢复，修改参数自动重走 Schema 校验',
          ],
          snippet:
            '@lens.tool(risk=ToolRisk.DESTRUCTIVE, require_approval=True)\ndef purge_records(table: str) -> dict: ...',
        },
        {
          id: 'ledger',
          num: '03',
          title: '账本、租约与幂等',
          subtitle: 'PostgreSQL Advisory Locks · SQLite FULL Sync · Fencing Tokens',
          points: [
            'REQUIRED 注入 idempotency_key；AUTO_HASH 忽略 timestamp / nonce / uuid',
            'CACHE_READ 绑定 TTL 与 authorization_fingerprint 防止跨权限缓存串数据',
          ],
          snippet:
            '@lens.tool(idempotency=IdempotencyPolicy.AUTO_HASH,\n           hash_ignore_keys=["timestamp", "nonce"])\ndef send_webhook(user_id: str, payload: dict): ...',
        },
        {
          id: 'artifacts',
          num: '04',
          title: '预算收敛与机密落盘',
          subtitle: 'UTF-8 Byte Cap · redact_then_store · KMS · Provenance GC',
          points: [
            '按 UTF-8 字节与条目数收敛内联输出，完整载荷落盘为内容寻址 ArtifactRef',
            'redact_then_store 配合 KMS 加密，血缘感知 GC (`actionlens gc`) 保护在用证据',
          ],
          snippet:
            'lens = ActionLens(\n    artifact_policy=ArtifactPolicy(mode="redact_then_store"),\n    encryption_provider=kms_provider,\n)',
        },
        {
          id: 'evidence',
          num: '05',
          title: '轨迹证据与评测导出',
          subtitle: 'JSONL · SHA-256 Chain · Static HTML Report · Inspect / SFT',
          points: [
            '逐事件 SHA-256 哈希链，离线即可校验轨迹完整性与防篡改',
            '一条命令导出离线 HTML 审计报告、EvalCaseCandidate 与 Inspect / SFT 样本',
          ],
          snippet:
            '$ actionlens verify run_01.jsonl\n$ actionlens report run_01.jsonl -o report.html\n$ actionlens export-eval runs/ --format inspect',
        },
      ],
    },
    workbench: {
      index: '代码接入',
      title: '零常驻服务，本地 SQLite 到生产 PostgreSQL',
      copy: '复制',
      copied: '已复制',
      tabs: [
        {
          id: 'quickstart',
          label: '快速上手',
          filename: 'quickstart.py',
          code: `from actionlens import ActionLens

lens = ActionLens(store=".actionlens")

@lens.tool(max_bytes=1000, max_inline_items=12)
def fetch_page(url: str) -> str:
    return http_get_text(url)

output = fetch_page("https://docs.example.com/architecture")
print(output.status, output.artifact_refs[0].uri)`,
        },
        {
          id: 'idempotency',
          label: '幂等与缓存',
          filename: 'idempotency.py',
          code: `from actionlens import ActionLens, IdempotencyPolicy, ToolRisk

lens = ActionLens.from_postgres("postgresql://app@db/actionlens")

@lens.tool(
    risk=ToolRisk.MUTATION,
    idempotency=IdempotencyPolicy.AUTO_HASH,
    hash_ignore_keys=["timestamp", "nonce", "uuid"],
    timeout_s=5.0,
)
def issue_refund(order_id: str, amount_cents: int, timestamp: int = 0) -> dict:
    return payments.refund(order_id=order_id, amount=amount_cents)

@lens.tool(
    risk=ToolRisk.READ,
    idempotency=IdempotencyPolicy.CACHE_READ,
    cache_ttl_s=120,
)
def get_account_balance(account_id: str) -> dict:
    return ledger.read_balance(account_id)`,
        },
        {
          id: 'artifacts',
          label: '审批与 KMS',
          filename: 'approval_and_artifacts.py',
          code: `from actionlens import ActionLens, ArtifactPolicy, ToolCallContext, ToolRisk

lens = ActionLens(
    store=".actionlens",
    artifact_policy=ArtifactPolicy(mode="redact_then_store"),
    encryption_provider=my_kms_provider,
)

@lens.tool(risk=ToolRisk.DESTRUCTIVE, require_approval=True, approval_ttl_s=900)
def delete_customer_export(bucket: str, key: str) -> dict:
    return storage.delete_object(bucket, key)

ctx = ToolCallContext(actor="ops-reviewer", authorization_fingerprint="role:sre")
res = lens.approve_and_resume("tkt_01j9x7m4", context=ctx)`,
        },
        {
          id: 'bridges',
          label: '生态桥接',
          filename: 'ecosystem_bridges.py',
          code: `from actionlens.bridges.mcp import GovernedMCPProxy
from actionlens.bridges.langgraph import wrap_langgraph_tools
from actionlens.telemetry import attach_otel_genai

proxy = GovernedMCPProxy(lens=lens, upstream=mcp_client)
safe_tools = wrap_langgraph_tools(lens, [search_kb, update_ticket])
attach_otel_genai(lens, include_raw_payloads=False)`,
        },
        {
          id: 'cli',
          label: 'CLI 运维',
          filename: 'terminal.sh',
          code: `pip install actionlens
pip install "actionlens[postgres,mcp,langgraph]"

actionlens tickets list --status pending
actionlens tickets approve tkt_01j9x7m4 --note "Verified staging scope"
actionlens verify .actionlens/runs/2026-11-21.jsonl
actionlens report .actionlens/runs/2026-11-21.jsonl -o audit-report.html
actionlens gc --older-than 14d --dry-run`,
        },
      ],
    },
    boundaries: {
      index: '工程边界',
      title: '克制范围，诚实面对分布式现实',
      specs: [
        { value: 'v1.5.6', label: 'Python 3.10+ · MIT' },
        { value: '1', unit: '个', label: '核心依赖 (Pydantic v2)' },
        { value: '2', unit: '种', label: 'SQLite / PostgreSQL 存储' },
        { value: 'SHA-256', label: '逐事件轨迹哈希链' },
      ],
      honestyHeading: '明确不做的三件事',
      honestyItems: [
        {
          title: '不是 Agent 框架',
          body: '不接管 Prompt、状态图或模型路由，仅守护工具调用边界。',
        },
        {
          title: '不伪造“精确一次”',
          body: '同步线程超时后落盘 UNCERTAIN 并锁死自动重试，通过回执对账结案。',
        },
        {
          title: '零强制控制面',
          body: '无需部署独立微服务即可运行，多 Worker 生产环境再切至 PostgreSQL。',
        },
      ],
      footerLinks: {
        repo: 'GitHub',
        pypi: 'PyPI',
        issues: 'Issues',
        license: 'MIT',
      },
    },
  },
  en: {
    nav: {
      simulator: 'Simulator',
      architecture: 'Architecture',
      code: 'Code',
      boundaries: 'Boundaries',
      github: 'GitHub',
      themeAria: 'Toggle dark and light mode',
    },
    hero: {
      meta: 'v1.5.6 · Python 3.10+ · Pydantic v2 only',
      headlineLine1: 'Deterministic governance',
      headlineLine2: 'at the AI agent tool boundary',
      subheadline:
        'Keep your existing agent stack untouched. One decorator adds byte budgets, idempotent ledgers, durable approvals, and SHA-256 trajectory evidence',
      ctaPrimary: 'Launch Simulator',
      ctaSecondary: 'Code Integration',
      copied: 'Copied',
      copy: 'Copy',
      telemetry: [
        { label: 'Inline cap', value: '1,000 B UTF-8' },
        { label: 'Idempotency', value: 'AUTO_HASH / REQUIRED' },
        { label: 'Sync timeout', value: 'UNCERTAIN fence' },
        { label: 'Evidence', value: 'JSONL · SHA-256' },
      ],
    },
    simulator: {
      index: 'Simulator',
      title: 'One tool call, with and without ActionLens',
      modeUngoverned: 'Ungoverned',
      modeGoverned: 'ActionLens',
      runButton: 'Run Call',
      retryButton: 'Simulate Retry',
      approveButton: 'Approve & Resume',
      denyButton: 'Deny Ticket',
      reconcileButton: 'Reconcile Receipt',
      metrics: {
        visibleBytes: 'Model-visible',
        rawBytes: 'Raw payload',
        sideEffects: 'Side effects',
      },
      outputTitle: 'StructuredToolOutput',
      evidenceTitle: 'SHA-256 Trajectory Chain (JSONL)',
      clearChain: 'Reset',
      scenarios: [
        {
          id: 'budget',
          shortLabel: 'Output Budget',
          title: 'UTF-8 Byte Cap & Local Artifact Spillover',
          toolSig: '@lens.tool(max_bytes=1000)',
          riskLabel: 'READ',
        },
        {
          id: 'idempotency',
          shortLabel: 'Idempotency',
          title: 'AUTO_HASH Replay Across Volatile Retry Fields',
          toolSig: 'IdempotencyPolicy.AUTO_HASH',
          riskLabel: 'MUTATION',
        },
        {
          id: 'approval',
          shortLabel: 'Approvals',
          title: 'Atomic Approval Tickets & Cross-Worker Resume',
          toolSig: 'risk=ToolRisk.DESTRUCTIVE',
          riskLabel: 'DESTRUCTIVE',
        },
        {
          id: 'uncertain',
          shortLabel: 'Uncertainty',
          title: 'Honest UNCERTAIN Fencing on Sync Timeouts',
          toolSig: 'timeout_s=5.0 · Fencing Token',
          riskLabel: 'MUTATION',
        },
      ],
    },
    architecture: {
      index: 'Architecture',
      title: 'Two planes without hijacking your stack',
      layers: [
        {
          id: 'runtime',
          num: '01',
          title: 'Host Runtime Integration',
          subtitle: 'LangGraph · PydanticAI · OpenAI Agents SDK · MCP Proxy · Temporal',
          points: [
            'Single core dependency (Pydantic v2); Postgres, MCP, and LangGraph stay optional extras',
            'OpenTelemetry GenAI mapping without leaking raw prompts or arguments into spans',
          ],
          snippet:
            '@lens.tool(max_bytes=1000)\ndef fetch_docs(url: str) -> str:\n    return http_get(url)',
        },
        {
          id: 'policy',
          num: '02',
          title: 'Policy & Durable Approvals',
          subtitle: 'READ · MUTATION · DESTRUCTIVE · Expiring Tickets',
          points: [
            'Approval tickets, ledger rows, and transactional outbox commit atomically',
            'Resumes across workers via explicit ToolCallContext with schema-checked arg hashes',
          ],
          snippet:
            '@lens.tool(risk=ToolRisk.DESTRUCTIVE, require_approval=True)\ndef purge_records(table: str) -> dict: ...',
        },
        {
          id: 'ledger',
          num: '03',
          title: 'Ledger, Leases & Idempotency',
          subtitle: 'PostgreSQL Advisory Locks · SQLite FULL Sync · Fencing Tokens',
          points: [
            'REQUIRED injects idempotency_key; AUTO_HASH strips timestamp, nonce, and uuid jitter',
            'CACHE_READ pairs TTL with authorization_fingerprint to prevent cross-tenant leaks',
          ],
          snippet:
            '@lens.tool(idempotency=IdempotencyPolicy.AUTO_HASH,\n           hash_ignore_keys=["timestamp", "nonce"])\ndef send_webhook(user_id: str, payload: dict): ...',
        },
        {
          id: 'artifacts',
          num: '04',
          title: 'Budgeted Outputs & Confidential Artifacts',
          subtitle: 'UTF-8 Byte Cap · redact_then_store · KMS · Provenance GC',
          points: [
            'Caps inline UTF-8 bytes and items while spilling full payloads to content-addressed ArtifactRef',
            'redact_then_store with KMS encryption and provenance-aware GC (`actionlens gc`)',
          ],
          snippet:
            'lens = ActionLens(\n    artifact_policy=ArtifactPolicy(mode="redact_then_store"),\n    encryption_provider=kms_provider,\n)',
        },
        {
          id: 'evidence',
          num: '05',
          title: 'Trajectory Evidence & Eval Export',
          subtitle: 'JSONL · SHA-256 Chain · Static HTML Report · Inspect / SFT',
          points: [
            'Per-event SHA-256 hash chain enables offline tamper verification',
            'Export static HTML audit reports, EvalCaseCandidate, and Inspect / SFT datasets',
          ],
          snippet:
            '$ actionlens verify run_01.jsonl\n$ actionlens report run_01.jsonl -o report.html\n$ actionlens export-eval runs/ --format inspect',
        },
      ],
    },
    workbench: {
      index: 'Integration',
      title: 'Zero mandatory daemon, SQLite locally to PostgreSQL in production',
      copy: 'Copy',
      copied: 'Copied',
      tabs: [
        {
          id: 'quickstart',
          label: 'Quick Start',
          filename: 'quickstart.py',
          code: `from actionlens import ActionLens

lens = ActionLens(store=".actionlens")

@lens.tool(max_bytes=1000, max_inline_items=12)
def fetch_page(url: str) -> str:
    return http_get_text(url)

output = fetch_page("https://docs.example.com/architecture")
print(output.status, output.artifact_refs[0].uri)`,
        },
        {
          id: 'idempotency',
          label: 'Idempotency & Cache',
          filename: 'idempotency.py',
          code: `from actionlens import ActionLens, IdempotencyPolicy, ToolRisk

lens = ActionLens.from_postgres("postgresql://app@db/actionlens")

@lens.tool(
    risk=ToolRisk.MUTATION,
    idempotency=IdempotencyPolicy.AUTO_HASH,
    hash_ignore_keys=["timestamp", "nonce", "uuid"],
    timeout_s=5.0,
)
def issue_refund(order_id: str, amount_cents: int, timestamp: int = 0) -> dict:
    return payments.refund(order_id=order_id, amount=amount_cents)

@lens.tool(
    risk=ToolRisk.READ,
    idempotency=IdempotencyPolicy.CACHE_READ,
    cache_ttl_s=120,
)
def get_account_balance(account_id: str) -> dict:
    return ledger.read_balance(account_id)`,
        },
        {
          id: 'artifacts',
          label: 'Approvals & KMS',
          filename: 'approval_and_artifacts.py',
          code: `from actionlens import ActionLens, ArtifactPolicy, ToolCallContext, ToolRisk

lens = ActionLens(
    store=".actionlens",
    artifact_policy=ArtifactPolicy(mode="redact_then_store"),
    encryption_provider=my_kms_provider,
)

@lens.tool(risk=ToolRisk.DESTRUCTIVE, require_approval=True, approval_ttl_s=900)
def delete_customer_export(bucket: str, key: str) -> dict:
    return storage.delete_object(bucket, key)

ctx = ToolCallContext(actor="ops-reviewer", authorization_fingerprint="role:sre")
res = lens.approve_and_resume("tkt_01j9x7m4", context=ctx)`,
        },
        {
          id: 'bridges',
          label: 'Bridges',
          filename: 'ecosystem_bridges.py',
          code: `from actionlens.bridges.mcp import GovernedMCPProxy
from actionlens.bridges.langgraph import wrap_langgraph_tools
from actionlens.telemetry import attach_otel_genai

proxy = GovernedMCPProxy(lens=lens, upstream=mcp_client)
safe_tools = wrap_langgraph_tools(lens, [search_kb, update_ticket])
attach_otel_genai(lens, include_raw_payloads=False)`,
        },
        {
          id: 'cli',
          label: 'CLI Ops',
          filename: 'terminal.sh',
          code: `pip install actionlens
pip install "actionlens[postgres,mcp,langgraph]"

actionlens tickets list --status pending
actionlens tickets approve tkt_01j9x7m4 --note "Verified staging scope"
actionlens verify .actionlens/runs/2026-11-21.jsonl
actionlens report .actionlens/runs/2026-11-21.jsonl -o audit-report.html
actionlens gc --older-than 14d --dry-run`,
        },
      ],
    },
    boundaries: {
      index: 'Boundaries',
      title: 'Explicit scope and distributed-systems honesty',
      specs: [
        { value: 'v1.5.6', label: 'Python 3.10+ · MIT' },
        { value: '1', unit: 'Dep', label: 'Pydantic v2 core only' },
        { value: '2', unit: 'Stores', label: 'SQLite & PostgreSQL' },
        { value: 'SHA-256', label: 'Chained JSONL evidence' },
      ],
      honestyHeading: 'Three explicit non-goals',
      honestyItems: [
        {
          title: 'Not an agent framework',
          body: 'Never takes over prompts, state graphs, or model routing.',
        },
        {
          title: 'No fake “exactly-once”',
          body: 'Sync timeouts persist UNCERTAIN and fence auto-retry until reconciled.',
        },
        {
          title: 'No required control plane',
          body: 'Runs in a local directory first; scale to PostgreSQL only when needed.',
        },
      ],
      footerLinks: {
        repo: 'GitHub',
        pypi: 'PyPI',
        issues: 'Issues',
        license: 'MIT',
      },
    },
  },
};
