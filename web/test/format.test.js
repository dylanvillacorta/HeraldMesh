import test from 'node:test';
import assert from 'node:assert/strict';
import { formatClockSkew, formatCountdown, formatDuration, formatRelative } from '../src/lib/format.js';

const BASE = Date.parse('2026-12-26T15:00:00.000Z');

test('formatRelative: valores pasados y futuros', () => {
  assert.equal(formatRelative('2026-12-26T14:59:55.000Z', BASE), 'ahora mismo');
  assert.equal(formatRelative('2026-12-26T14:59:30.000Z', BASE), 'hace 30 s');
  assert.equal(formatRelative('2026-12-26T14:57:00.000Z', BASE), 'hace 3 min');
  assert.equal(formatRelative('2026-12-26T13:00:00.000Z', BASE), 'hace 2 h');
  assert.equal(formatRelative('2026-12-23T15:00:00.000Z', BASE), 'hace 3 d');
  assert.equal(formatRelative('2026-12-26T15:00:45.000Z', BASE), 'en 45 s');
  assert.equal(formatRelative('2026-12-26T15:05:00.000Z', BASE), 'en 5 min');
  assert.equal(formatRelative(null, BASE), 'nunca');
});

test('formatCountdown: minutos, horas y caducado', () => {
  assert.equal(formatCountdown('2026-12-26T15:14:05.000Z', BASE), '14:05');
  assert.equal(formatCountdown('2026-12-26T16:02:03.000Z', BASE), '01:02:03');
  assert.equal(formatCountdown('2026-12-26T14:59:00.000Z', BASE), 'caducado');
});

test('formatClockSkew y formatDuration', () => {
  assert.equal(formatClockSkew(0), '0 ms');
  assert.equal(formatClockSkew(420), '+420 ms');
  assert.equal(formatClockSkew(42_500), '+43 s');
  assert.equal(formatClockSkew(-71_000), '−1 min 11 s');
  assert.equal(formatDuration(212), '212 ms');
  assert.equal(formatDuration(1400), '1,4 s');
  assert.equal(formatDuration(1460), '1,5 s');
});
