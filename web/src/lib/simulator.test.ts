import test from 'node:test';
import assert from 'node:assert/strict';
import {
  appendEvidenceEntry,
  canonicalIdempotencyKey,
  reconcileUncertainOutcome,
  resolveApprovalTicket,
  runScenarioSimulation,
  truncateToUtf8Budget,
  utf8ByteLength,
} from './simulator';

test('truncateToUtf8Budget strictly respects UTF-8 byte cap including multibyte characters', () => {
  const text = 'ActionLens 工具边界治理协议'.repeat(80);
  const res = truncateToUtf8Budget(text, 100);
  assert.equal(res.truncated, true);
  assert.ok(res.previewBytes <= 100);
  assert.equal(utf8ByteLength(res.preview), res.previewBytes);
});

test('canonicalIdempotencyKey ignores unstable fields and produces identical keys', () => {
  const k1 = canonicalIdempotencyKey(
    'send_refund_notice',
    { user_id: 'u1', text: 'hello', timestamp: 100, nonce: 'abc' },
    ['timestamp', 'nonce']
  );
  const k2 = canonicalIdempotencyKey(
    'send_refund_notice',
    { text: 'hello', user_id: 'u1', timestamp: 999, nonce: 'xyz' },
    ['timestamp', 'nonce']
  );
  assert.equal(k1, k2);
});

test('governed budget scenario truncates to <=1000 bytes and emits ArtifactRef', () => {
  const outcome = runScenarioSimulation('budget', true);
  assert.equal(outcome.status, 'SUCCEEDED');
  assert.ok(outcome.model_visible_bytes <= 1000);
  assert.ok(outcome.raw_payload_bytes > 10000);
  assert.ok(outcome.artifact_ref?.uri.startsWith('.actionlens/artifacts/'));
});

test('governed idempotency replay prevents duplicate side effects on retry', () => {
  const first = runScenarioSimulation('idempotency', true, 1);
  const replay = runScenarioSimulation('idempotency', true, 2);
  assert.equal(first.status, 'SUCCEEDED');
  assert.equal(replay.status, 'IDEMPOTENT_REPLAY');
  assert.equal(replay.side_effects_executed, 1);
  assert.equal(first.idempotency_key, replay.idempotency_key);
});

test('approval ticket transitions cleanly to APPROVED or DENIED', () => {
  const pending = runScenarioSimulation('approval', true);
  assert.equal(pending.status, 'APPROVAL_PENDING');
  assert.equal(pending.side_effects_executed, 0);

  const approved = resolveApprovalTicket(pending, 'APPROVED');
  assert.equal(approved.status, 'SUCCEEDED');
  assert.equal(approved.side_effects_executed, 1);

  const denied = resolveApprovalTicket(pending, 'DENIED');
  assert.equal(denied.status, 'DENIED');
  assert.equal(denied.side_effects_executed, 0);
});

test('UNCERTAIN timeout blocks retry and reconciles with provider receipt', () => {
  const uncertain = runScenarioSimulation('uncertain', true);
  assert.equal(uncertain.status, 'UNCERTAIN');
  const reconciled = reconcileUncertainOutcome(uncertain);
  assert.equal(reconciled.status, 'RECONCILED');
  assert.equal(reconciled.side_effects_executed, 1);
});

test('appendEvidenceEntry links each event prev_hash to the previous event_hash', () => {
  const o1 = runScenarioSimulation('budget', true);
  const o2 = runScenarioSimulation('idempotency', true, 2);
  const c1 = appendEvidenceEntry([], o1);
  const c2 = appendEvidenceEntry(c1, o2);
  assert.equal(c2.length, 2);
  assert.equal(c2[0].prev_hash, '0000000000000000');
  assert.equal(c2[1].prev_hash, c2[0].event_hash);
  assert.notEqual(c2[1].event_hash, c2[0].event_hash);
});
