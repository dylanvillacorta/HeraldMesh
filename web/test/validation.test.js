import test from 'node:test';
import assert from 'node:assert/strict';
import {
  normalizeSetupCode,
  validateCategory,
  validateClientName,
  validateDestination,
  validateHistoryDays,
  validateInviteCode,
  validateNodeId,
  validateNodeUrl,
  validatePassword,
  validateRateLimit,
  validateSetupCode,
} from '../src/lib/validation.js';

test('validation: código inicial, contraseña y nombre de nodo', () => {
  assert.equal(validateSetupCode('ABCD-EFGH'), null);
  assert.equal(validateSetupCode('abcdefgh'), null);
  assert.equal(normalizeSetupCode('abcdefgh'), 'ABCD-EFGH');
  assert.equal(normalizeSetupCode(' abcd-efgh '), 'ABCD-EFGH');
  assert.ok(validateSetupCode('123'));

  assert.equal(validatePassword('123456789012'), null);
  assert.ok(validatePassword('corta'));

  assert.equal(validateNodeId('n1'), null);
  assert.equal(validateNodeId('srv-eu-01'), null);
  assert.ok(validateNodeId('-n1'));
  assert.ok(validateNodeId('N1'));
});

test('validation: regla N2 para direcciones de nodo', () => {
  assert.equal(validateNodeUrl('', false), null);
  assert.ok(validateNodeUrl('', true));
  assert.equal(validateNodeUrl('https://n1.ejemplo.com', true), null);
  assert.equal(validateNodeUrl('http://localhost:8080', true), null);
  assert.equal(validateNodeUrl('http://127.0.0.1:18081', true), null);
  assert.equal(validateNodeUrl('http://192.168.1.20:8080', true), null);
  assert.equal(validateNodeUrl('http://heraldmesh:8080', true), null);

  assert.ok(validateNodeUrl('http://n1.ejemplo.com', true));
  assert.ok(validateNodeUrl('https://user:pass@n1.ejemplo.com', true));
  assert.ok(validateNodeUrl('https://n1.ejemplo.com/notify', true));
  assert.ok(validateNodeUrl('https://n1.ejemplo.com?a=1', true));
});

test('validation: invitación, cliente, límite, categoría e historial', () => {
  assert.equal(validateInviteCode('hm1_abc123'), null);
  assert.ok(validateInviteCode('abc123'));

  assert.equal(validateClientName('Servidores'), null);
  assert.ok(validateClientName(''));
  assert.ok(validateClientName('a'.repeat(81)));

  assert.equal(validateRateLimit(60), null);
  assert.ok(validateRateLimit(0));
  assert.ok(validateRateLimit(6001));

  assert.equal(validateCategory(''), null);
  assert.equal(validateCategory('Alertas-Prod'), null);
  assert.ok(validateCategory(' alertas'));
  assert.ok(validateCategory('a'.repeat(65)));

  assert.equal(validateHistoryDays(30), null);
  assert.ok(validateHistoryDays(0));
  assert.ok(validateHistoryDays(366));
});

test('validation: destinos Telegram y Email', () => {
  const tgErr = validateDestination(
    { name: 'Guardia', type: 'telegram', config: { chat_id: '' }, secrets: { bot_token: '' } },
    false
  );
  assert.ok(tgErr['config.chat_id']);
  assert.ok(tgErr['secrets.bot_token']);

  const tgEditOk = validateDestination(
    { name: 'Guardia', type: 'telegram', config: { chat_id: '@canal' }, secrets: { bot_token: '' } },
    true
  );
  assert.deepEqual(tgEditOk, {});

  const emailNoneErr = validateDestination(
    {
      name: 'SMTP',
      type: 'email',
      config: {
        host: 'smtp.ejemplo.com',
        port: 25,
        security: 'none',
        username: 'user',
        from: 'a@ejemplo.com',
        to: ['b@ejemplo.com'],
      },
      secrets: { password: 'secret' },
    },
    false
  );
  assert.ok(emailNoneErr['config.security']);

  const emailEditNoneWithSavedPassErr = validateDestination(
    {
      name: 'SMTP',
      type: 'email',
      config: {
        host: 'smtp.ejemplo.com',
        port: 25,
        security: 'none',
        username: '',
        from: 'a@ejemplo.com',
        to: ['b@ejemplo.com'],
      },
      secrets: { password: '' },
    },
    true,
    { hasExistingPassword: true }
  );
  assert.ok(emailEditNoneWithSavedPassErr['config.security']);
});
