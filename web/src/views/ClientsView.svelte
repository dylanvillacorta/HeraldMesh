<script>
  import { onMount } from 'svelte';
  import Icon from '../components/Icon.svelte';
  import StatusBadge from '../components/StatusBadge.svelte';
  import RelativeTime from '../components/RelativeTime.svelte';
  import Modal from '../components/Modal.svelte';
  import ConfirmDialog from '../components/ConfirmDialog.svelte';
  import CopyField from '../components/CopyField.svelte';
  import EmptyState from '../components/EmptyState.svelte';
  import { ApiError } from '../lib/api.js';
  import { validateClientName, validateRateLimit } from '../lib/validation.js';
  import { formatNumber } from '../lib/format.js';

  /**
   * @type {{
   *   api: ReturnType<typeof import('../lib/api.js').createApiClient>,
   *   onNavigate?: (view: 'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster') => void,
   * }}
   */
  let { api, onNavigate } = $props();

  let clients = $state([]);
  let loading = $state(true);
  let loadError = $state('');
  let feedback = $state('');
  let nowMs = $state(Date.now());

  // Crear / renombrar cliente
  let clientModalOpen = $state(false);
  let editingClient = $state(null);
  let clientName = $state('');
  let clientFieldError = $state('');
  let clientFormError = $state('');
  let clientBusy = $state(false);

  // Generar / editar token
  let tokenModalOpen = $state(false);
  let tokenClient = $state(null);
  let editingToken = $state(null);
  let tokenRateLimit = $state('60');
  let tokenFieldError = $state('');
  let tokenFormError = $state('');
  let tokenBusy = $state(false);

  // Token recién generado (solo se muestra una vez)
  let newSecretModal = $state(null);

  // Confirmación destructiva
  let confirmState = $state(null);
  let confirmBusy = $state(false);
  let confirmError = $state('');

  let busyIds = $state(new Set());

  async function loadClients() {
    loadError = '';
    try {
      const data = await api.get('/api/clients');
      clients = data.clients ?? [];
      nowMs = Date.now();
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudieron cargar los clientes.';
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    loadClients();
  });

  function setBusyId(id, active) {
    const next = new Set(busyIds);
    if (active) next.add(id);
    else next.delete(id);
    busyIds = next;
  }

  function openCreateClient() {
    editingClient = null;
    clientName = '';
    clientFieldError = '';
    clientFormError = '';
    clientModalOpen = true;
  }

  function openRenameClient(client) {
    editingClient = client;
    clientName = client.name;
    clientFieldError = '';
    clientFormError = '';
    clientModalOpen = true;
  }

  async function submitClient(event) {
    event.preventDefault();
    clientFieldError = '';
    clientFormError = '';
    const errMsg = validateClientName(clientName);
    if (errMsg) {
      clientFieldError = errMsg;
      return;
    }
    clientBusy = true;
    try {
      if (editingClient) {
        await api.patch(`/api/clients/${editingClient.id}`, { name: clientName.trim() });
        feedback = `Cliente «${clientName.trim()}» actualizado.`;
      } else {
        await api.post('/api/clients', { name: clientName.trim() });
        feedback = `Cliente «${clientName.trim()}» creado.`;
      }
      clientModalOpen = false;
      await loadClients();
    } catch (err) {
      if (err instanceof ApiError && err.field === 'name') {
        clientFieldError = err.message;
      } else {
        clientFormError = err instanceof ApiError ? err.message : 'No se pudo guardar el cliente.';
      }
    } finally {
      clientBusy = false;
    }
  }

  async function toggleClient(client) {
    setBusyId(client.id, true);
    feedback = '';
    loadError = '';
    try {
      await api.patch(`/api/clients/${client.id}`, { enabled: !client.enabled });
      feedback = client.enabled
        ? `Cliente «${client.name}» deshabilitado. Sus tokens responderán 401.`
        : `Cliente «${client.name}» habilitado de nuevo.`;
      await loadClients();
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudo cambiar el estado del cliente.';
    } finally {
      setBusyId(client.id, false);
    }
  }

  function askDeleteClient(client) {
    confirmError = '';
    confirmState = {
      type: 'delete-client',
      title: 'Borrar cliente',
      itemName: client.name,
      consequence:
        'Esta acción no se puede deshacer. Se borrarán también todos sus tokens y las rutas asociadas a ellos (cascada).',
      confirmLabel: 'Borrar cliente',
      client,
    };
  }

  function openCreateToken(client) {
    tokenClient = client;
    editingToken = null;
    tokenRateLimit = '60';
    tokenFieldError = '';
    tokenFormError = '';
    tokenModalOpen = true;
  }

  function openEditToken(client, token) {
    tokenClient = client;
    editingToken = token;
    tokenRateLimit = String(token.rate_limit);
    tokenFieldError = '';
    tokenFormError = '';
    tokenModalOpen = true;
  }

  async function submitToken(event) {
    event.preventDefault();
    tokenFieldError = '';
    tokenFormError = '';
    const errMsg = validateRateLimit(tokenRateLimit);
    if (errMsg) {
      tokenFieldError = errMsg;
      return;
    }
    const rate = Number(tokenRateLimit);
    tokenBusy = true;
    try {
      if (editingToken) {
        await api.patch(`/api/clients/${tokenClient.id}/tokens/${editingToken.id}`, { rate_limit: rate });
        feedback = `Límite del token ${editingToken.prefix} actualizado a ${formatNumber(rate)}/min.`;
        tokenModalOpen = false;
      } else {
        const result = await api.post(`/api/clients/${tokenClient.id}/tokens`, { rate_limit: rate });
        tokenModalOpen = false;
        newSecretModal = {
          clientName: tokenClient.name,
          prefix: result.token.prefix,
          secret: result.secret,
          curl: [
            'curl -X POST https://notifier.tudominio.com/notify \\',
            `  -H "Authorization: Bearer ${result.secret}" \\`,
            '  -H "Content-Type: application/json" \\',
            '  -d \'{"title":"Prueba","message":"Hola desde HeraldMesh"}\'',
          ].join('\n'),
        };
      }
      await loadClients();
    } catch (err) {
      if (err instanceof ApiError && err.field === 'rate_limit') {
        tokenFieldError = err.message;
      } else {
        tokenFormError = err instanceof ApiError ? err.message : 'No se pudo guardar el token.';
      }
    } finally {
      tokenBusy = false;
    }
  }

  async function toggleToken(client, token) {
    setBusyId(token.id, true);
    feedback = '';
    loadError = '';
    try {
      await api.patch(`/api/clients/${client.id}/tokens/${token.id}`, { enabled: !token.enabled });
      feedback = token.enabled
        ? `Token ${token.prefix} pausado. Puedes reanudarlo cuando lo necesites.`
        : `Token ${token.prefix} reactivado.`;
      await loadClients();
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudo cambiar el estado del token.';
    } finally {
      setBusyId(token.id, false);
    }
  }

  function askRevokeToken(client, token) {
    confirmError = '';
    confirmState = {
      type: 'revoke-token',
      title: 'Revocar token',
      itemName: `${token.prefix} (${client.name})`,
      consequence:
        'Revocar es definitivo y no se puede deshacer. Las rutas de este token se eliminarán y cualquier cliente que lo use recibirá 401. Si un nodo está aislado, el token seguirá activo allí hasta que vuelva a sincronizar.',
      confirmLabel: 'Revocar token',
      client,
      token,
    };
  }

  async function executeConfirm() {
    if (!confirmState) return;
    confirmBusy = true;
    confirmError = '';
    try {
      if (confirmState.type === 'delete-client') {
        await api.del(`/api/clients/${confirmState.client.id}`);
        feedback = `Cliente «${confirmState.client.name}» borrado.`;
      } else if (confirmState.type === 'revoke-token') {
        await api.del(`/api/clients/${confirmState.client.id}/tokens/${confirmState.token.id}`);
        feedback = `Token ${confirmState.token.prefix} revocado.`;
      }
      confirmState = null;
      await loadClients();
    } catch (err) {
      confirmError = err instanceof ApiError ? err.message : 'No se pudo completar la acción.';
    } finally {
      confirmBusy = false;
    }
  }
</script>

<div class="stack">
  <div class="section-header">
    <div class="section-title">
      <h1>Clientes y tokens</h1>
      <p class="muted small">Cada cliente agrupa los tokens de las aplicaciones que envían notificaciones.</p>
    </div>
    <div class="section-actions">
      <button type="button" class="btn btn-primary" onclick={openCreateClient}>
        <Icon name="plus" size={16} />
        <span>Nuevo cliente</span>
      </button>
    </div>
  </div>

  {#if feedback}
    <div class="alert alert-ok" role="status" aria-live="polite">
      <Icon name="ok" size={16} />
      <div class="alert-body">{feedback}</div>
    </div>
  {/if}

  {#if loadError}
    <div class="alert alert-error" role="alert">
      <Icon name="error" size={16} />
      <div class="alert-body">{loadError}</div>
      <button type="button" class="btn btn-sm" onclick={loadClients}>Reintentar</button>
    </div>
  {/if}

  {#if loading}
    <p class="muted">Cargando clientes…</p>
  {:else if clients.length === 0}
    <EmptyState
      title="Aún no hay clientes"
      description="Los clientes organizan los tokens que usan tus servidores o servicios para llamar a POST /notify."
      secondaryText="Orden sugerido: primero crea un destino, luego un cliente y su token, después configura sus rutas y envía una prueba."
      actionLabel="Crear primer cliente"
      onAction={openCreateClient}
    />
  {:else}
    <div class="stack">
      {#each clients as client (client.id)}
        <article class="panel">
          <div class="client-head">
            <div class="stack-sm min-w-0">
              <div class="cluster-row">
                <h2 class="wrap-anywhere">{client.name}</h2>
                <StatusBadge
                  label={client.enabled ? 'Habilitado' : 'Deshabilitado'}
                  tone={client.enabled ? 'ok' : 'warn'}
                />
              </div>
              <p class="small muted">
                ID <code class="mono">{client.id}</code> · Actualizado <RelativeTime iso={client.updated_at} {nowMs} /> por
                <code class="mono">{client.updated_by}</code>
              </p>
            </div>
            <div class="cluster-row">
              <button type="button" class="btn btn-primary btn-sm" onclick={() => openCreateToken(client)}>
                <Icon name="plus" size={14} />
                <span>Generar token</span>
              </button>
              <button type="button" class="btn btn-sm" onclick={() => openRenameClient(client)}>Renombrar</button>
              <button
                type="button"
                class="btn btn-sm"
                disabled={busyIds.has(client.id)}
                onclick={() => toggleClient(client)}
              >
                {client.enabled ? 'Deshabilitar' : 'Habilitar'}
              </button>
              <button type="button" class="btn btn-danger btn-sm" onclick={() => askDeleteClient(client)}>
                Borrar
              </button>
            </div>
          </div>

          {#if !client.enabled}
            <div class="alert alert-warn client-alert">
              <div class="alert-body">
                Este cliente está deshabilitado: todos sus tokens responden 401 hasta que lo habilites de nuevo.
              </div>
            </div>
          {/if}

          {#if !client.tokens || client.tokens.length === 0}
            <div class="client-empty-tokens">
              <span class="muted small">Este cliente todavía no tiene tokens.</span>
              <button type="button" class="btn btn-sm" onclick={() => openCreateToken(client)}>
                Generar primer token
              </button>
            </div>
          {:else}
            <div class="table-wrap">
              <table class="data-table">
                <thead>
                  <tr>
                    <th>Prefijo</th>
                    <th>Estado</th>
                    <th>Límite</th>
                    <th>Actualizado</th>
                    <th>Acciones</th>
                  </tr>
                </thead>
                <tbody>
                  {#each client.tokens as token (token.id)}
                    <tr>
                      <td data-label="Prefijo">
                        <code class="mono">{token.prefix}</code>
                      </td>
                      <td data-label="Estado">
                        <StatusBadge
                          label={token.enabled ? 'Activo' : 'Pausado'}
                          tone={token.enabled ? 'ok' : 'warn'}
                        />
                      </td>
                      <td data-label="Límite" class="tabular">
                        {formatNumber(token.rate_limit)} / min
                      </td>
                      <td data-label="Actualizado">
                        <RelativeTime iso={token.updated_at} {nowMs} />
                      </td>
                      <td class="actions-cell">
                        <div class="cluster-row">
                          <button
                            type="button"
                            class="btn btn-sm"
                            onclick={() => openEditToken(client, token)}
                          >
                            Límite
                          </button>
                          <button
                            type="button"
                            class="btn btn-sm"
                            disabled={busyIds.has(token.id)}
                            onclick={() => toggleToken(client, token)}
                          >
                            {token.enabled ? 'Pausar' : 'Reanudar'}
                          </button>
                          <button
                            type="button"
                            class="btn btn-danger btn-sm"
                            onclick={() => askRevokeToken(client, token)}
                          >
                            Revocar
                          </button>
                        </div>
                      </td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            </div>
          {/if}
        </article>
      {/each}
    </div>
  {/if}
</div>

<!-- Diálogo de cliente -->
<Modal
  open={clientModalOpen}
  title={editingClient ? 'Renombrar cliente' : 'Nuevo cliente'}
  onClose={() => { if (!clientBusy) clientModalOpen = false; }}
>
  <form id="client-form" class="form-grid" novalidate onsubmit={submitClient}>
    {#if clientFormError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{clientFormError}</div></div>
    {/if}
    <div class="field">
      <label for="client-name">Nombre del cliente</label>
      <input
        id="client-name"
        type="text"
        maxlength="80"
        placeholder="Servidores de producción"
        bind:value={clientName}
        aria-invalid={Boolean(clientFieldError)}
        aria-describedby="client-name-help"
      />
      <p id="client-name-help" class={clientFieldError ? 'field-error' : 'field-hint'}>
        {clientFieldError || 'De 1 a 80 caracteres.'}
      </p>
    </div>
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={clientBusy} onclick={() => (clientModalOpen = false)}>
      Cancelar
    </button>
    <button type="submit" form="client-form" class="btn btn-primary" disabled={clientBusy}>
      {clientBusy ? 'Guardando…' : editingClient ? 'Guardar nombre' : 'Crear cliente'}
    </button>
  {/snippet}
</Modal>

<!-- Diálogo de token -->
<Modal
  open={tokenModalOpen}
  title={editingToken ? `Cambiar límite (${editingToken.prefix})` : `Generar token para ${tokenClient?.name ?? ''}`}
  onClose={() => { if (!tokenBusy) tokenModalOpen = false; }}
>
  <form id="token-form" class="form-grid" novalidate onsubmit={submitToken}>
    {#if tokenFormError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{tokenFormError}</div></div>
    {/if}
    <div class="field">
      <label for="token-rate">Límite por minuto (por nodo)</label>
      <input
        id="token-rate"
        type="number"
        min="1"
        max="6000"
        step="1"
        bind:value={tokenRateLimit}
        aria-invalid={Boolean(tokenFieldError)}
        aria-describedby="token-rate-help"
      />
      <p id="token-rate-help" class={tokenFieldError ? 'field-error' : 'field-hint'}>
        {tokenFieldError || 'Entre 1 y 6000 mensajes por minuto. Por defecto es 60.'}
      </p>
    </div>
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={tokenBusy} onclick={() => (tokenModalOpen = false)}>
      Cancelar
    </button>
    <button type="submit" form="token-form" class="btn btn-primary" disabled={tokenBusy}>
      {tokenBusy ? 'Guardando…' : editingToken ? 'Guardar límite' : 'Generar token'}
    </button>
  {/snippet}
</Modal>

<!-- Token recién generado -->
<Modal
  open={Boolean(newSecretModal)}
  title="Token generado"
  wide
  onClose={() => (newSecretModal = null)}
>
  {#if newSecretModal}
    <div class="stack">
      <div class="alert alert-warn" role="note">
        <div class="alert-body">
          Guarda este token ahora: por seguridad solo se muestra esta vez y únicamente se almacena su hash.
        </div>
      </div>

      <CopyField label={`Token para ${newSecretModal.clientName}`} value={newSecretModal.secret} buttonLabel="Copiar token" />
      <CopyField label="Ejemplo con curl" value={newSecretModal.curl} multiline buttonLabel="Copiar curl" />

      <p class="small muted">
        Recuerda asignar destinos a este token en la pantalla de Rutas; sin rutas, <code>POST /notify</code> responderá 422.
      </p>
    </div>
  {/if}
  {#snippet footer()}
    {#if onNavigate}
      <button
        type="button"
        class="btn"
        onclick={() => {
          newSecretModal = null;
          onNavigate('rutas');
        }}
      >
        Ir a Rutas
      </button>
    {/if}
    <button type="button" class="btn btn-primary" onclick={() => (newSecretModal = null)}>Ya lo guardé</button>
  {/snippet}
</Modal>

<!-- Confirmación de borrado / revocación -->
<ConfirmDialog
  open={Boolean(confirmState)}
  title={confirmState?.title ?? ''}
  itemName={confirmState?.itemName ?? ''}
  consequence={confirmState?.consequence ?? ''}
  confirmLabel={confirmState?.confirmLabel ?? 'Confirmar'}
  busy={confirmBusy}
  error={confirmError}
  onConfirm={executeConfirm}
  onCancel={() => (confirmState = null)}
/>

<style>
  .client-head {
    display: flex;
    flex-wrap: wrap;
    align-items: flex-start;
    justify-content: space-between;
    gap: 0.75rem;
    padding: 0.9rem 1rem;
    border-bottom: 1px solid var(--border);
  }

  .client-empty-tokens {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 0.6rem;
    padding: 0.8rem 1rem;
  }
</style>
