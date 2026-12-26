import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_VIEW, parseHash, viewHref } from '../src/lib/router.js';

test('router: resuelve hashes válidos y por defecto', () => {
  assert.equal(parseHash(''), DEFAULT_VIEW);
  assert.equal(parseHash('#/'), 'mensajes');
  assert.equal(parseHash('#/clientes'), 'clientes');
  assert.equal(parseHash('#/DESTINOS'), 'destinos');
  assert.equal(parseHash('#/rutas'), 'rutas');
  assert.equal(parseHash('#/cluster?x=1'), 'cluster');
  assert.equal(parseHash('#/desconocido'), DEFAULT_VIEW);
  assert.equal(viewHref('cluster'), '#/cluster');
});
