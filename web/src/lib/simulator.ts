export type ScenarioId = 'budget' | 'idempotency' | 'approval' | 'uncertain';

export type GovernanceStatus =
  | 'SUCCEEDED'
  | 'CACHE_HIT'
  | 'IDEMPOTENT_REPLAY'
  | 'APPROVAL_PENDING'
  | 'DENIED'
  | 'UNCERTAIN'
  | 'RECONCILED'
  | 'CONTEXT_OVERFLOW'
  | 'DUPLICATE_MUTATION'
  | 'UNAPPROVED_EXECUTION'
  | 'BLIND_RETRY_CORRUPTION';

export interface ArtifactRef {
  descriptor_id: string;
  uri: string;
  bytes: number;
  sha256: string;
  redacted: boolean;
}

export interface EvidenceEntry {
  seq: number;
  call_id: string;
  event_type: string;
  tool_name: string;
  status: GovernanceStatus;
  prev_hash: string;
  event_hash: string;
  timestamp: string;
  note: string;
}

export interface SimulationOutcome {
  scenario: ScenarioId;
  governed: boolean;
  status: GovernanceStatus;
  tool_name: string;
  risk: 'READ' | 'MUTATION' | 'DESTRUCTIVE';
  model_visible_bytes: number;
  raw_payload_bytes: number;
  side_effects_executed: number;
  summary_zh: string;
  summary_en: string;
  ticket_id?: string;
  ticket_state?: 'PENDING' | 'APPROVED' | 'DENIED';
  fencing_token?: number;
  idempotency_key?: string;
  artifact_ref?: ArtifactRef;
  structured_output: Record<string, unknown>;
}

/**
 * Deterministic 64-bit FNV-1a derived hex digest for reproducible
 * client-side evidence chain demonstration (matches ActionLens SHA-256 chain semantics).
 */
export function computeChainDigest(payload: string, prevHash: string): string {
  const input = `${prevHash}|${payload}`;
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < input.length; i++) {
    const c = input.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 0x01000193);
    h2 = Math.imul(h2 ^ ((c << 5) ^ i), 0x27d4eb2d);
  }
  const partA = (h1 >>> 0).toString(16).padStart(8, '0');
  const partB = (h2 >>> 0).toString(16).padStart(8, '0');
  return `${partA}${partB}`;
}

/**
 * Computes UTF-8 byte length accurately in both browser and Node environments.
 */
export function utf8ByteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

/**
 * Truncates a string cleanly to a UTF-8 byte budget without splitting surrogate pairs.
 */
export function truncateToUtf8Budget(text: string, maxBytes: number): {
  preview: string;
  truncated: boolean;
  originalBytes: number;
  previewBytes: number;
} {
  const originalBytes = utf8ByteLength(text);
  if (originalBytes <= maxBytes) {
    return { preview: text, truncated: false, originalBytes, previewBytes: originalBytes };
  }
  const encoder = new TextEncoder();
  let preview = '';
  let used = 0;
  for (const ch of text) {
    const len = encoder.encode(ch).length;
    if (used + len > maxBytes) break;
    preview += ch;
    used += len;
  }
  return { preview, truncated: true, originalBytes, previewBytes: used };
}

/**
 * Computes canonical AUTO_HASH idempotency key after stripping unstable model-invented fields.
 */
export function canonicalIdempotencyKey(
  toolName: string,
  args: Record<string, unknown>,
  ignoreKeys: string[] = ['timestamp', 'nonce', 'uuid']
): string {
  const ignored = new Set(ignoreKeys);
  const filtered: Record<string, unknown> = {};
  for (const key of Object.keys(args).sort()) {
    if (!ignored.has(key)) {
      filtered[key] = args[key];
    }
  }
  const digest = computeChainDigest(`${toolName}:${JSON.stringify(filtered)}`, 'idemp:v1');
  return `auto_${digest.slice(0, 12)}`;
}

export function runScenarioSimulation(
  scenario: ScenarioId,
  governed: boolean,
  attempt: number = 1
): SimulationOutcome {
  if (scenario === 'budget') {
    const rawPage =
      'ActionLens crawled 24,860 bytes of HTML documentation, navigation menus, and table dumps... '.repeat(275);
    const rawBytes = utf8ByteLength(rawPage);

    if (!governed) {
      return {
        scenario,
        governed: false,
        status: 'CONTEXT_OVERFLOW',
        tool_name: 'fetch_page',
        risk: 'READ',
        model_visible_bytes: rawBytes,
        raw_payload_bytes: rawBytes,
        side_effects_executed: 1,
        summary_zh: '原始 24.8 KB 网页正文直接回灌模型上下文，挤占推理窗口并抬高 Token 成本。',
        summary_en: 'Raw 24.8 KB crawled HTML injected directly into model context, exhausting window budget.',
        structured_output: {
          status: 'RAW_UNBOUNDED',
          returned_bytes: rawBytes,
          warning: 'Context window budget exceeded (24x over 1000B policy)',
          payload_head: rawPage.slice(0, 110) + ' ... [24,750 more bytes injected]',
        },
      };
    }

    const bounded = truncateToUtf8Budget(rawPage, 1000);
    const artifactDigest = computeChainDigest(rawPage.slice(0, 256), 'artifact:v1');
    const artifact_ref: ArtifactRef = {
      descriptor_id: `art_${artifactDigest.slice(0, 10)}`,
      uri: `.actionlens/artifacts/${artifactDigest}.txt`,
      bytes: rawBytes,
      sha256: `${artifactDigest}9e4c2a1b`,
      redacted: true,
    };

    return {
      scenario,
      governed: true,
      status: 'SUCCEEDED',
      tool_name: 'fetch_page',
      risk: 'READ',
      model_visible_bytes: bounded.previewBytes,
      raw_payload_bytes: rawBytes,
      side_effects_executed: 1,
      artifact_ref,
      summary_zh: '输出严格收敛至 1,000 UTF-8 字节预算内，完整载荷落盘为本地 Artifact 并附带脱敏预览。',
      summary_en: 'Model-visible output bounded to 1,000 UTF-8 bytes; full payload stored as local ArtifactRef.',
      structured_output: {
        status: 'SUCCEEDED',
        result_summary: `${bounded.preview.slice(0, 118)}…`,
        output_budget: { max_bytes: 1000, inline_bytes: bounded.previewBytes, truncated: true },
        artifact_refs: [artifact_ref],
      },
    };
  }

  if (scenario === 'idempotency') {
    const args1 = { user_id: 'u_42', text: 'Refund order #9081', timestamp: 1732150101 };
    const args2 = { user_id: 'u_42', text: 'Refund order #9081', timestamp: 1732150109 };
    const key1 = canonicalIdempotencyKey('send_refund_notice', args1, ['timestamp', 'nonce']);
    const key2 = canonicalIdempotencyKey('send_refund_notice', args2, ['timestamp', 'nonce']);
    const isReplay = attempt > 1 && key1 === key2;

    if (!governed) {
      return {
        scenario,
        governed: false,
        status: 'DUPLICATE_MUTATION',
        tool_name: 'send_refund_notice',
        risk: 'MUTATION',
        model_visible_bytes: 164,
        raw_payload_bytes: 164,
        side_effects_executed: Math.max(2, attempt),
        summary_zh: '模型仅改动 timestamp 字段发起重试，未治理工具重复执行了外部写操作。',
        summary_en: 'Model retried with a different timestamp; ungoverned tool executed duplicate external mutations.',
        structured_output: {
          status: 'DUPLICATE_SIDE_EFFECT',
          attempt_count: Math.max(2, attempt),
          calls: [args1, args2],
          impact: 'Duplicate webhook & refund notice dispatched to user u_42',
        },
      };
    }

    return {
      scenario,
      governed: true,
      status: isReplay ? 'IDEMPOTENT_REPLAY' : 'SUCCEEDED',
      tool_name: 'send_refund_notice',
      risk: 'MUTATION',
      model_visible_bytes: 192,
      raw_payload_bytes: 192,
      side_effects_executed: 1,
      idempotency_key: key1,
      fencing_token: 17,
      summary_zh: isReplay
        ? 'AUTO_HASH 忽略易变字段 timestamp 后命中同一幂等键，直接重放账本结果，零重复副作用。'
        : '首次写入获得租约与 fencing token #17，后续重试将自动匹配幂等键并安全重放。',
      summary_en: isReplay
        ? 'AUTO_HASH ignored volatile timestamp and matched existing ledger key; replayed cached outcome with 0 extra side effects.'
        : 'First mutation acquired lease & fencing token #17; subsequent retries match the canonical key safely.',
      structured_output: {
        status: isReplay ? 'IDEMPOTENT_REPLAY' : 'SUCCEEDED',
        idempotency_policy: 'AUTO_HASH',
        hash_ignore_keys: ['timestamp', 'nonce'],
        idempotency_key: key1,
        fencing_token: 17,
        side_effects_executed: 1,
        replayed_from_ledger: isReplay,
      },
    };
  }

  if (scenario === 'approval') {
    if (!governed) {
      return {
        scenario,
        governed: false,
        status: 'UNAPPROVED_EXECUTION',
        tool_name: 'drop_staging_records',
        risk: 'DESTRUCTIVE',
        model_visible_bytes: 148,
        raw_payload_bytes: 148,
        side_effects_executed: 1,
        summary_zh: '高风险删除工具缺少持久化审批闸门，Agent 幻觉直接触发生产表数据清空。',
        summary_en: 'Destructive tool lacked a durable approval gate; agent hallucination wiped staging records immediately.',
        structured_output: {
          status: 'UNAPPROVED_MUTATION',
          deleted_rows: 1420,
          approval_ticket: null,
          recoverable: false,
        },
      };
    }

    return {
      scenario,
      governed: true,
      status: 'APPROVAL_PENDING',
      tool_name: 'drop_staging_records',
      risk: 'DESTRUCTIVE',
      model_visible_bytes: 238,
      raw_payload_bytes: 238,
      side_effects_executed: 0,
      ticket_id: 'tkt_01j9x7m4',
      ticket_state: 'PENDING',
      fencing_token: 24,
      summary_zh: '高风险操作已原子化挂起并生成可过期审批单，等待人工批准或拒绝后可跨进程恢复执行。',
      summary_en: 'Destructive call paused atomically with an expiring approval ticket; resumable across workers once decided.',
      structured_output: {
        status: 'APPROVAL_PENDING',
        ticket_id: 'tkt_01j9x7m4',
        expires_in_sec: 900,
        requested_args_hash: 'sha256:9f24c8a1b7e0',
        side_effects_executed: 0,
        resume_hint: 'Use lens.approve(ticket_id) or CLI `actionlens tickets`',
      },
    };
  }

  // scenario === 'uncertain'
  if (!governed) {
    return {
      scenario,
      governed: false,
      status: 'BLIND_RETRY_CORRUPTION',
      tool_name: 'charge_invoice',
      risk: 'MUTATION',
      model_visible_bytes: 180,
      raw_payload_bytes: 180,
      side_effects_executed: 2,
      summary_zh: '同步扣款线程超时后，原始框架误判失败并盲目重试，导致同一账单被扣款两次。',
      summary_en: 'Sync payment thread timed out; naive framework retried blindly, double-charging the invoice.',
      structured_output: {
        status: 'ERROR_THEN_RETRY',
        raw_exception: 'TimeoutError: upstream stripe gateway did not respond in 5.0s',
        blind_retries: 1,
        actual_charges: 2,
      },
    };
  }

  return {
    scenario,
    governed: true,
    status: 'UNCERTAIN',
    tool_name: 'charge_invoice',
    risk: 'MUTATION',
    model_visible_bytes: 264,
    raw_payload_bytes: 264,
    side_effects_executed: 1,
    fencing_token: 31,
    summary_zh: 'Python 无法强杀已派发线程，ActionLens 诚实标记为 UNCERTAIN 并锁死自动重试，等待凭据对账。',
    summary_en: 'Since Python cannot force-stop a running thread, ActionLens persists UNCERTAIN and blocks auto-retry until reconciled.',
    structured_output: {
      status: 'UNCERTAIN',
      reason: 'MUTATION_THREAD_TIMEOUT',
      auto_retry_blocked: true,
      fencing_token: 31,
      reconciliation_required: true,
      next_action: 'Query provider receipt & call lens.reconcile(call_id, evidence=...)',
    },
  };
}

export function resolveApprovalTicket(
  current: SimulationOutcome,
  decision: 'APPROVED' | 'DENIED'
): SimulationOutcome {
  if (current.scenario !== 'approval' || !current.governed) {
    return current;
  }

  if (decision === 'APPROVED') {
    return {
      ...current,
      status: 'SUCCEEDED',
      ticket_state: 'APPROVED',
      side_effects_executed: 1,
      summary_zh: '审批单已批准并校验参数哈希一致，原上下文安全恢复执行并写入审计账本。',
      summary_en: 'Ticket approved with verified args hash; execution resumed safely and committed to ledger.',
      structured_output: {
        status: 'SUCCEEDED',
        ticket_id: current.ticket_id,
        decision: 'APPROVED',
        execution_args_hash: 'sha256:9f24c8a1b7e0',
        outbox_status: 'DISPATCHED',
        deleted_rows: 1420,
      },
    };
  }

  return {
    ...current,
    status: 'DENIED',
    ticket_state: 'DENIED',
    side_effects_executed: 0,
    summary_zh: '审批单被人工拒绝，破坏性工具零执行，拒绝理由同步记录进不可篡改轨迹链。',
    summary_en: 'Ticket denied by operator; destructive tool never ran, and denial rationale was sealed in trajectory.',
    structured_output: {
      status: 'DENIED',
      ticket_id: current.ticket_id,
      decision: 'DENIED',
      side_effects_executed: 0,
      reason: 'Operator rejected destructive table purge',
    },
  };
}

export function reconcileUncertainOutcome(current: SimulationOutcome): SimulationOutcome {
  if (current.scenario !== 'uncertain' || !current.governed) {
    return current;
  }
  return {
    ...current,
    status: 'RECONCILED',
    side_effects_executed: 1,
    summary_zh: '已核验上游支付回执 `ch_3Qx9aL`，原子写入对账事件并将 UNCERTAIN 结案为已确认成功。',
    summary_en: 'Verified upstream receipt `ch_3Qx9aL`; atomic reconciliation event resolved UNCERTAIN to confirmed success.',
    structured_output: {
      status: 'RECONCILED',
      resolved_outcome: 'SUCCEEDED',
      provider_receipt_id: 'ch_3Qx9aL',
      fencing_token: current.fencing_token,
      duplicate_charges_prevented: true,
    },
  };
}

export function appendEvidenceEntry(
  chain: EvidenceEntry[],
  outcome: SimulationOutcome,
  timestamp = '2026-11-21T08:42:00Z'
): EvidenceEntry[] {
  const prev = chain[chain.length - 1];
  const seq = prev ? prev.seq + 1 : 1;
  const prev_hash = prev ? prev.event_hash : '0000000000000000';
  const call_id = `call_${String(seq).padStart(3, '0')}_${outcome.scenario.slice(0, 4)}`;
  const event_type = outcome.governed ? `governance.${outcome.status.toLowerCase()}` : 'ungoverned.incident';
  const event_hash = computeChainDigest(
    `${seq}:${call_id}:${outcome.tool_name}:${outcome.status}:${outcome.side_effects_executed}`,
    prev_hash
  );

  const entry: EvidenceEntry = {
    seq,
    call_id,
    event_type,
    tool_name: outcome.tool_name,
    status: outcome.status,
    prev_hash,
    event_hash,
    timestamp,
    note: outcome.governed ? 'SHA-256 linked' : 'Unprotected call',
  };

  return [...chain.slice(-5), entry];
}
