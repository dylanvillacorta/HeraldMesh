<script>
  import { onMount } from 'svelte';
  import Icon from '../components/Icon.svelte';
  import StatusBadge from '../components/StatusBadge.svelte';
  import RelativeTime from '../components/RelativeTime.svelte';
  import Modal from '../components/Modal.svelte';
  import EmptyState from '../components/EmptyState.svelte';
  import { ApiError } from '../lib/api.js';
  import { DELIVERY_STATUS, DESTINATION_TYPES, MESSAGE_STATUS } from '../lib/constants.js';
  import { formatExact } from '../lib/format.js';

  /**
   * @type {{
   *   api: ReturnType<typeof import('../lib/api.js').createApiClient>,
   *   onNavigate?: (view: 'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster') => void,
   * }}
   */
  let { api, onNavigate } = $props();

  let messages = $state([]);
  let nextCursor = $state(null);
  let clients = $state([]);
  let destinations = $state([]);

  // Filtros
  let filterStatus = $state('');
  let filterClientId = $state('');
  let filterDestinationId = $state('');
  let filterCategory = $state('');
  let appliedCategory = $state('');

  let loading = $state(true);
  let loadingMore = $state(false);
  let loadError = $state('');
  let lastUpdated = $state(null);
  let nowMs = $state(Date.now());
  let manualRefreshing = $state(false);
  let filtersOpen = $state(
    typeof window !== 'undefined' ? window.matchMedia('(min-width: 861px)').matches : true
  );

  // Secuenciador para descartar respuestas obsoletas si cambian los filtros o el detalle abierto.
  let listSeq = 0;
  let detailSeq = 0;

  // Detalle abierto
  let detailId = $state(null);
  let detailData = $state(null);
  let detailLoading = $state(false);
  let detailError = $state('');
  let retrying = $state(false);
  let retryFeedback = $state('');

  let activeFilterCount = $derived(
    [filterStatus, filterClientId, filterDestinationId, appliedCategory].filter(Boolean).length
  );

  let hasFilters = $derived(
    Boolean(filterStatus || filterClientId || filterDestinationId || appliedCategory || filterCategory.trim())
  );

  let canRetryDetail = $derived(
    Boolean(detailData?.deliveries?.some((d) => d.status === 'failed'))
  );

  function buildQuery(before = null) {
    const params = new URLSearchParams();
    if (filterStatus) params.set('status', filterStatus);
    if (filterClientId) params.set('client_id', filterClientId);
    if (filterDestinationId) params.set('destination_id', filterDestinationId);
    if (appliedCategory) params.set('category', appliedCategory);
    if (before) params.set('before', before);
    params.set('limit', '50');
    return params.toString();
  }

  async function loadFiltersData() {
    try {
      const [cData, dData] = await Promise.all([
        api.get('/api/clients'),
        api.get('/api/destinations'),
      ]);
      clients = cData.clients ?? [];
      destinations = dData.destinations ?? [];
    } catch {
      // No bloquear el historial si fallan las listas de filtro.
    }
  }

  async function loadMessages({ silent = false, manual = false } = {}) {
    const seq = ++listSeq;
    if (manual) {
      manualRefreshing = true;
    } else if (!silent) {
      loading = true;
      loadError = '';
    }
    try {
      const data = await api.get(`/api/messages?${buildQuery()}`);
      if (seq !== listSeq) return;
      messages = data.messages ?? [];
      nextCursor = data.next ?? null;
      lastUpdated = new Date().toISOString();
      nowMs = Date.now();
      loadError = '';
    } catch (err) {
      if (seq !== listSeq) return;
      if (!silent) {
        loadError = err instanceof ApiError ? err.message : 'No se pudo cargar el historial de mensajes.';
      }
    } finally {
      if (seq === listSeq) {
        loading = false;
        manualRefreshing = false;
      }
    }
  }

  async function loadMore() {
    if (!nextCursor || loadingMore) return;
    const seq = listSeq;
    loadingMore = true;
    try {
      const data = await api.get(`/api/messages?${buildQuery(nextCursor)}`);
      if (seq !== listSeq) return;
      const seen = new Set(messages.map((m) => m.id));
      const added = (data.messages ?? []).filter((m) => !seen.has(m.id));
      messages = [...messages, ...added];
      nextCursor = data.next ?? null;
      nowMs = Date.now();
    } catch (err) {
      if (seq !== listSeq) return;
      loadError = err instanceof ApiError ? err.message : 'No se pudieron cargar más mensajes.';
    } finally {
      loadingMore = false;
    }
  }

  async function openDetail(id) {
    const seq = ++detailSeq;
    detailId = id;
    detailLoading = true;
    detailError = '';
    retryFeedback = '';
    try {
      const data = await api.get(`/api/messages/${encodeURIComponent(id)}`);
      if (seq !== detailSeq || detailId !== id) return;
      detailData = data;
    } catch (err) {
      if (seq !== detailSeq || detailId !== id) return;
      detailError = err instanceof ApiError ? err.message : 'No se pudo cargar el detalle del mensaje.';
      detailData = null;
    } finally {
      if (seq === detailSeq) {
        detailLoading = false;
      }
    }
  }

  async function refreshDetailSilent() {
    if (!detailId) return;
    const targetId = detailId;
    const seq = detailSeq;
    try {
      const data = await api.get(`/api/messages/${encodeURIComponent(targetId)}`);
      if (seq !== detailSeq || detailId !== targetId) return;
      detailData = data;
    } catch {
      // Mantener el detalle actual en pantalla durante el refresco automático.
    }
  }

  function closeDetail() {
    detailSeq += 1;
    detailId = null;
    detailData = null;
    detailError = '';
    retryFeedback = '';
  }

  async function retryMessage() {
    if (!detailData || retrying) return;
    const targetId = detailData.id;
    retrying = true;
    detailError = '';
    retryFeedback = '';
    try {
      const updated = await api.post(`/api/messages/${encodeURIComponent(targetId)}/retry`);
      if (detailId === targetId) {
        detailData = { ...detailData, ...updated, message: detailData.message };
        retryFeedback = 'Reintento encolado. Los destinos fallidos se volverán a intentar.';
      }
      // Actualizar la fila en memoria para no perder páginas adicionales ya cargadas.
      if (messages.length > 50) {
        messages = messages.map((m) => (m.id === targetId ? { ...m, ...updated } : m));
      } else {
        await loadMessages({ silent: true });
      }
    } catch (err) {
      detailError = err instanceof ApiError ? err.message : 'No se pudo reintentar el envío.';
    } finally {
      retrying = false;
    }
  }

  function clearFilters() {
    filterStatus = '';
    filterClientId = '';
    filterDestinationId = '';
    filterCategory = '';
    appliedCategory = '';
    loadMessages();
  }

  function handleFilterSubmit(event) {
    event.preventDefault();
    appliedCategory = filterCategory.trim();
    loadMessages();
  }

  onMount(() => {
    loadFiltersData();
    loadMessages();

    const interval = setInterval(() => {
      if (document.visibilityState !== 'visible') return;
      if (loadingMore) return;
      // Si el usuario ya cargó páginas adicionales, no truncar su lista; solo actualizar la primera vista si no está paginado.
      if (messages.length <= 50) {
        loadMessages({ silent: true });
      }
      if (detailId && !retrying) {
        refreshDetailSilent();
      }
      nowMs = Date.now();
    }, 5000);

    return () => clearInterval(interval);
  });
</script>

<div class="stack">
  <div class="section-header">
    <div class="section-title">
      <h1>Mensajes</h1>
      <p class="muted small">
        Historial y estado por destino.
        {#if lastUpdated}
          Actualizado <RelativeTime iso={lastUpdated} {nowMs} />.
        {/if}
      </p>
    </div>
    <div class="section-actions">
      <button type="button" class="btn btn-sm" disabled={manualRefreshing} onclick={() => loadMessages({ silent: true, manual: true })}>
        <Icon name="refresh" size={15} />
        <span>{manualRefreshing ? 'Actualizando…' : 'Actualizar'}</span>
      </button>
    </div>
  </div>

  <!-- Filtros -->
  <details class="panel filter-details" bind:open={filtersOpen}>
    <summary class="filter-summary">
      <span>Filtros</span>
      {#if activeFilterCount > 0}
        <span class="badge badge-pending">
          {activeFilterCount} activo{activeFilterCount === 1 ? '' : 's'}
        </span>
      {/if}
    </summary>
    <form class="filter-bar" onsubmit={handleFilterSubmit}>
      <div class="field">
        <label for="msg-filter-status">Estado</label>
        <select id="msg-filter-status" bind:value={filterStatus} onchange={() => loadMessages()}>
          <option value="">Todos</option>
          <option value="failed">Fallido</option>
          <option value="partial">Parcial</option>
          <option value="pending">Pendiente</option>
          <option value="sent">Enviado</option>
        </select>
      </div>

      <div class="field">
        <label for="msg-filter-client">Cliente</label>
        <select id="msg-filter-client" bind:value={filterClientId} onchange={() => loadMessages()}>
          <option value="">Todos</option>
          {#each clients as c (c.id)}
            <option value={c.id}>{c.name}</option>
          {/each}
        </select>
      </div>

      <div class="field">
        <label for="msg-filter-dest">Destino</label>
        <select id="msg-filter-dest" bind:value={filterDestinationId} onchange={() => loadMessages()}>
          <option value="">Todos</option>
          {#each destinations as d (d.id)}
            <option value={d.id}>{d.name}</option>
          {/each}
        </select>
      </div>

      <div class="field">
        <label for="msg-filter-cat">Categoría</label>
        <input
          id="msg-filter-cat"
          type="search"
          placeholder="Ej.: alertas"
          bind:value={filterCategory}
        />
      </div>

      <div class="filter-actions">
        <button type="submit" class="btn btn-primary btn-sm">Filtrar</button>
        {#if hasFilters}
          <button type="button" class="btn btn-sm" onclick={clearFilters}>Limpiar</button>
        {/if}
      </div>
    </form>
  </details>

  {#if loadError}
    <div class="alert alert-error" role="alert">
      <Icon name="error" size={16} />
      <div class="alert-body">{loadError}</div>
      <button type="button" class="btn btn-sm" onclick={() => loadMessages()}>Reintentar</button>
    </div>
  {/if}

  {#if loading}
    <p class="muted">Cargando mensajes…</p>
  {:else if messages.length === 0}
    {#if hasFilters}
      <EmptyState
        title="Sin resultados para estos filtros"
        description="Prueba quitando algún filtro para ver el resto del historial."
        actionLabel="Limpiar filtros"
        onAction={clearFilters}
      />
    {:else}
      <EmptyState
        title="Todavía no hay mensajes"
        description="Aquí aparecerá cada notificación que reciba POST /notify, con su estado por destino, intentos y errores."
        secondaryText="Orden sugerido: crea un destino, luego un cliente y su token, configura sus rutas y envía una prueba."
        actionLabel="Ir a Destinos"
        onAction={() => onNavigate?.('destinos')}
      />
    {/if}
  {:else}
    <div class="panel">
      <div class="table-wrap">
        <table class="data-table">
          <thead>
            <tr>
              <th>Estado</th>
              <th>Título</th>
              <th>Cliente</th>
              <th>Categoría</th>
              <th>Destinos</th>
              <th>Fecha</th>
              <th>Acción</th>
            </tr>
          </thead>
          <tbody>
            {#each messages as msg (msg.id)}
              {@const meta = MESSAGE_STATUS[msg.status] ?? { label: msg.status, tone: 'neutral' }}
              {@const sentCount = (msg.deliveries ?? []).filter((d) => d.status === 'sent').length}
              {@const failedCount = (msg.deliveries ?? []).filter((d) => d.status === 'failed').length}
              <tr>
                <td data-label="Estado">
                  <StatusBadge label={meta.label} tone={meta.tone} />
                </td>
                <td data-label="Título" class="wrap-cell msg-title-cell">
                  {msg.title || '(Sin título)'}
                </td>
                <td data-label="Cliente" class="wrap-cell">
                  <span>{msg.client_name}</span>
                </td>
                <td data-label="Categoría" class="wrap-cell">
                  {#if msg.category}
                    <code class="mono wrap-anywhere">{msg.category}</code>
                  {:else}
                    <span class="muted small">Por defecto</span>
                  {/if}
                </td>
                <td data-label="Destinos" class="tabular">
                  <span>{sentCount}/{(msg.deliveries ?? []).length}{#if failedCount > 0}{' · '}<span class="err-count">{failedCount} fallido{failedCount === 1 ? '' : 's'}</span>{/if}</span>
                </td>
                <td data-label="Fecha">
                  <RelativeTime iso={msg.created_at} {nowMs} />
                </td>
                <td class="actions-cell">
                  <button type="button" class="btn btn-sm" onclick={() => openDetail(msg.id)}>
                    Ver detalle
                  </button>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </div>

    {#if nextCursor}
      <div class="load-more-row">
        <button type="button" class="btn" disabled={loadingMore} onclick={loadMore}>
          {loadingMore ? 'Cargando más…' : 'Cargar más mensajes'}
        </button>
      </div>
    {/if}
  {/if}
</div>

<Modal open={Boolean(detailId)} title="Detalle del mensaje" wide onClose={closeDetail}>
  {#if detailLoading && !detailData}
    <p class="muted">Cargando detalle…</p>
  {:else if detailData}
    {@const meta = MESSAGE_STATUS[detailData.status] ?? { label: detailData.status, tone: 'neutral' }}
    <div class="stack">
      {#if retryFeedback}
        <div class="alert alert-ok" role="status" aria-live="polite">
          <Icon name="ok" size={16} />
          <div class="alert-body">{retryFeedback}</div>
        </div>
      {/if}
      {#if detailError}
        <div class="alert alert-error" role="alert">
          <Icon name="error" size={16} />
          <div class="alert-body">{detailError}</div>
        </div>
      {/if}

      <div class="spread-row">
        <StatusBadge label={meta.label} tone={meta.tone} />
        <span class="small muted wrap-anywhere">
          ID: <code class="mono">{detailData.id}</code>
        </span>
      </div>

      <div class="stack-sm">
        <h3 class="wrap-anywhere">{detailData.title || '(Sin título)'}</h3>
        <pre class="code-block message-text">{detailData.message ?? ''}</pre>
      </div>

      <dl class="detail-meta">
        <div>
          <dt>Cliente</dt>
          <dd class="wrap-anywhere">{detailData.client_name} (<code class="mono">{detailData.token_prefix}</code>)</dd>
        </div>
        <div>
          <dt>Categoría</dt>
          <dd class="wrap-anywhere">{detailData.category ? detailData.category : 'Por defecto'}</dd>
        </div>
        <div>
          <dt>Dueño actual</dt>
          <dd class="mono">{detailData.owner} (turno {detailData.turn})</dd>
        </div>
        <div>
          <dt>Creado</dt>
          <dd title={formatExact(detailData.created_at)}>{formatExact(detailData.created_at)}</dd>
        </div>
        <div>
          <dt>Caduca</dt>
          <dd title={formatExact(detailData.expires_at)}>{formatExact(detailData.expires_at)}</dd>
        </div>
      </dl>

      <div class="stack-sm">
        <h3>Entregas por destino</h3>
        {#each detailData.deliveries ?? [] as d (d.destination_id)}
          {@const dMeta = DELIVERY_STATUS[d.status] ?? { label: d.status, tone: 'neutral' }}
          <div class="panel panel-pad stack-sm">
            <div class="spread-row">
              <div class="cluster-row">
                <strong class="wrap-anywhere">{d.destination_name}</strong>
                <span class="small muted">{DESTINATION_TYPES[d.type] ?? d.type}</span>
              </div>
              <StatusBadge label={dMeta.label} tone={dMeta.tone} />
            </div>
            <p class="small muted tabular">
              Intentos: {d.attempts}
              {#if d.status === 'pending' && d.next_at}
                · Próximo intento: <RelativeTime iso={d.next_at} {nowMs} />
              {/if}
              · Actualizado: <RelativeTime iso={d.updated_at} {nowMs} />
            </p>
            {#if d.last_error}
              <div class="alert alert-error" role="note">
                <div class="alert-body mono small">{d.last_error}</div>
              </div>
            {/if}
          </div>
        {/each}
      </div>
    </div>
  {:else if detailError}
    <div class="alert alert-error" role="alert"><div class="alert-body">{detailError}</div></div>
  {/if}

  {#snippet footer()}
    <button type="button" class="btn" onclick={closeDetail}>Cerrar</button>
    {#if canRetryDetail}
      <button type="button" class="btn btn-primary" disabled={retrying} onclick={retryMessage}>
        {retrying ? 'Reintentando…' : 'Reintentar fallidos'}
      </button>
    {/if}
  {/snippet}
</Modal>

<style>
  .filter-summary {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    min-height: 40px;
    padding: 0.5rem 0.9rem;
    cursor: pointer;
    font-weight: 600;
    font-size: 0.92rem;
    color: var(--text);
    list-style: none;
  }

  .filter-summary::-webkit-details-marker {
    display: none;
  }

  .filter-summary::after {
    content: '';
    margin-left: auto;
    width: 0.5rem;
    height: 0.5rem;
    border-right: 2px solid var(--text-muted);
    border-bottom: 2px solid var(--text-muted);
    transform: rotate(-45deg);
    transition: transform 0.15s ease;
  }

  .filter-details[open] .filter-summary::after {
    transform: rotate(45deg);
  }

  .filter-details[open] .filter-summary {
    border-bottom: 1px solid var(--border);
  }

  .filter-bar {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr)) auto;
    gap: 0.75rem;
    align-items: end;
    padding: 0.85rem 0.9rem;
  }

  @media (min-width: 861px) {
    .filter-summary {
      min-height: 36px;
      padding: 0.35rem 0.9rem;
    }
  }

  .filter-actions {
    display: flex;
    gap: 0.45rem;
  }

  @media (max-width: 900px) {
    .filter-bar {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
    .filter-actions {
      grid-column: 1 / -1;
    }
  }

  @media (max-width: 480px) {
    .filter-bar {
      grid-template-columns: minmax(0, 1fr);
    }
  }

  .msg-title-cell {
    max-width: 280px;
    font-weight: 550;
  }

  @media (max-width: 780px) {
    .msg-title-cell {
      max-width: none;
    }
  }

  .err-count {
    color: var(--error-text);
    font-weight: 600;
  }

  .load-more-row {
    display: flex;
    justify-content: center;
    padding: 0.5rem 0;
  }

  .message-text {
    font-family: var(--font-sans);
    font-size: 0.93rem;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
  }

  .detail-meta {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 0.6rem 1rem;
    padding: 0.75rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--surface-subtle);
    font-size: 0.88rem;
  }

  .detail-meta dt {
    font-size: 0.76rem;
    font-weight: 600;
    color: var(--text-muted);
    text-transform: uppercase;
    letter-spacing: 0.03em;
  }

  @media (max-width: 520px) {
    .detail-meta {
      grid-template-columns: minmax(0, 1fr);
    }
  }
</style>
