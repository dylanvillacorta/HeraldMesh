<script>
  import { onMount } from 'svelte';
  import Icon from '../components/Icon.svelte';
  import StatusBadge from '../components/StatusBadge.svelte';
  import EmptyState from '../components/EmptyState.svelte';
  import Modal from '../components/Modal.svelte';
  import ConfirmDialog from '../components/ConfirmDialog.svelte';
  import { ApiError } from '../lib/api.js';
  import { DESTINATION_TYPES } from '../lib/constants.js';
  import { validateCategory } from '../lib/validation.js';

  /**
   * @type {{
   *   api: ReturnType<typeof import('../lib/api.js').createApiClient>,
   *   onNavigate?: (view: 'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster') => void,
   * }}
   */
  let { api, onNavigate } = $props();

  let clients = $state([]);
  let destinations = $state([]);
  let routes = $state([]);
  let loading = $state(true);
  let loadError = $state('');
  let feedback = $state('');

  let selectedTokenId = $state('');

  // Modal de edición de categoría
  let modalOpen = $state(false);
  let editingExisting = $state(false);
  let formCategory = $state('');
  let formDestIds = $state(new Set());
  let categoryError = $state('');
  let formError = $state('');
  let saving = $state(false);

  // Confirmar borrado de categoría
  let deleteCatTarget = $state(null);
  let deleteBusy = $state(false);
  let deleteError = $state('');

  let allTokens = $derived.by(() => {
    /** @type {Array<{ id: string, prefix: string, enabled: boolean, clientName: string, clientEnabled: boolean }>} */
    const list = [];
    for (const c of clients) {
      for (const t of c.tokens ?? []) {
        list.push({
          id: t.id,
          prefix: t.prefix,
          enabled: t.enabled,
          clientName: c.name,
          clientEnabled: c.enabled,
        });
      }
    }
    return list;
  });

  let selectedToken = $derived(allTokens.find((t) => t.id === selectedTokenId) ?? null);

  let destById = $derived(new Map(destinations.map((d) => [d.id, d])));

  let tokenGroups = $derived.by(() => {
    if (!selectedTokenId) return [];
    /** @type {Map<string, string[]>} */
    const grouped = new Map();
    for (const r of routes) {
      if (r.token_id !== selectedTokenId) continue;
      const list = grouped.get(r.category) ?? [];
      list.push(r.destination_id);
      grouped.set(r.category, list);
    }

    const categories = Array.from(grouped.keys()).sort((a, b) => {
      if (a === '') return -1;
      if (b === '') return 1;
      return a.localeCompare(b, 'es');
    });

    // «Por defecto» siempre aparece primero.
    if (!grouped.has('')) {
      categories.unshift('');
    }

    return categories.map((category) => ({
      category,
      destinationIds: grouped.get(category) ?? [],
    }));
  });

  let selectedTokenHasAnyRoute = $derived(
    routes.some((r) => r.token_id === selectedTokenId)
  );

  async function loadAll() {
    loadError = '';
    try {
      const [cData, dData, rData] = await Promise.all([
        api.get('/api/clients'),
        api.get('/api/destinations'),
        api.get('/api/routes'),
      ]);
      clients = cData.clients ?? [];
      destinations = dData.destinations ?? [];
      routes = rData.routes ?? [];

      if (!selectedTokenId || !allTokens.some((t) => t.id === selectedTokenId)) {
        selectedTokenId = allTokens[0]?.id ?? '';
      }
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudieron cargar las rutas.';
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    loadAll();
  });

  function openNewCategory() {
    editingExisting = false;
    formCategory = '';
    formDestIds = new Set();
    categoryError = '';
    formError = '';
    modalOpen = true;
  }

  function openEditCategory(category, currentIds) {
    editingExisting = true;
    formCategory = category;
    formDestIds = new Set(currentIds);
    categoryError = '';
    formError = '';
    modalOpen = true;
  }

  function toggleDest(id) {
    const next = new Set(formDestIds);
    if (next.has(id)) next.delete(id);
    else next.add(id);
    formDestIds = next;
  }

  async function submitCategory(event) {
    event.preventDefault();
    categoryError = '';
    formError = '';

    if (!selectedTokenId) return;
    const catErr = validateCategory(formCategory);
    if (catErr) {
      categoryError = catErr;
      return;
    }

    saving = true;
    try {
      await api.put('/api/routes', {
        token_id: selectedTokenId,
        category: formCategory,
        destination_ids: Array.from(formDestIds),
      });
      const label = formCategory === '' ? 'Por defecto' : formCategory;
      feedback =
        formDestIds.size === 0
          ? `Se quitaron todos los destinos de la categoría «${label}».`
          : `Rutas de la categoría «${label}» guardadas.`;
      modalOpen = false;
      await loadAll();
    } catch (err) {
      if (err instanceof ApiError && err.field === 'category') {
        categoryError = err.message;
      } else {
        formError = err instanceof ApiError ? err.message : 'No se pudieron guardar las rutas.';
      }
    } finally {
      saving = false;
    }
  }

  async function confirmDeleteCategory() {
    if (!deleteCatTarget || !selectedTokenId) return;
    deleteBusy = true;
    deleteError = '';
    try {
      await api.put('/api/routes', {
        token_id: selectedTokenId,
        category: deleteCatTarget.category,
        destination_ids: [],
      });
      const label = deleteCatTarget.category === '' ? 'Por defecto' : deleteCatTarget.category;
      feedback = `Categoría «${label}» quitada de este token.`;
      deleteCatTarget = null;
      await loadAll();
    } catch (err) {
      deleteError = err instanceof ApiError ? err.message : 'No se pudo quitar la categoría.';
    } finally {
      deleteBusy = false;
    }
  }
</script>

<div class="stack">
  <div class="section-header">
    <div class="section-title">
      <h1>Rutas</h1>
      <p class="muted small">
        Decide a qué destinos se envía cada categoría de un token. Sin ruta, el mensaje recibe 422.
      </p>
    </div>
    {#if selectedToken && destinations.length > 0}
      <div class="section-actions">
        <button type="button" class="btn btn-primary" onclick={openNewCategory}>
          <Icon name="plus" size={16} />
          <span>Nueva categoría</span>
        </button>
      </div>
    {/if}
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
      <button type="button" class="btn btn-sm" onclick={loadAll}>Reintentar</button>
    </div>
  {/if}

  {#if loading}
    <p class="muted">Cargando rutas…</p>
  {:else if destinations.length === 0}
    <EmptyState
      title="Primero crea un destino"
      description="Las rutas conectan los tokens con los destinos (Telegram o correo). Todavía no tienes destinos configurados."
      actionLabel="Ir a Destinos"
      onAction={() => onNavigate?.('destinos')}
    />
  {:else if allTokens.length === 0}
    <EmptyState
      title="Primero crea un cliente y su token"
      description="Necesitas al menos un token para definir a qué destinos llegarán sus mensajes."
      actionLabel="Ir a Clientes y tokens"
      onAction={() => onNavigate?.('clientes')}
    />
  {:else}
    <div class="panel panel-pad stack-sm">
      <div class="field field-select-wide">
        <label for="route-token-select">Token</label>
        <select id="route-token-select" bind:value={selectedTokenId}>
          {#each allTokens as tok (tok.id)}
            <option value={tok.id}>
              {tok.clientName} — {tok.prefix}{tok.enabled && tok.clientEnabled ? '' : ' (inactivo)'}
            </option>
          {/each}
        </select>
      </div>
      {#if selectedToken && (!selectedToken.enabled || !selectedToken.clientEnabled)}
        <p class="small muted">
          Este token no está operativo ahora ({!selectedToken.clientEnabled ? 'cliente deshabilitado' : 'token pausado'}), pero puedes editar sus rutas.
        </p>
      {/if}
    </div>

    {#if selectedToken && !selectedTokenHasAnyRoute}
      <div class="alert alert-warn" role="alert">
        <Icon name="warn" size={16} />
        <div class="alert-body">
          <strong>Este token no tiene ninguna ruta.</strong>
          Cualquier llamada a <code>POST /notify</code> con este token responderá 422 hasta que asignes al menos un destino.
        </div>
      </div>
    {/if}

    <div class="alert alert-info" role="note">
      <Icon name="info" size={16} />
      <div class="alert-body">
        Las categorías distinguen mayúsculas de minúsculas. Si llega un mensaje con una categoría que no tiene ruta,
        el servicio responde 422: no usa la ruta «Por defecto» para que el error sea visible.
      </div>
    </div>

    <div class="stack">
      {#each tokenGroups as group (group.category === '' ? '__default__' : group.category)}
        {@const isDefault = group.category === ''}
        {@const label = isDefault ? 'Por defecto' : group.category}
        <article class="panel panel-pad stack-sm route-card">
          <div class="spread-row">
            <div class="cluster-row">
              <h2 class={isDefault ? 'wrap-anywhere' : 'mono wrap-anywhere'}>{label}</h2>
              {#if isDefault}
                <StatusBadge label="Sin categoría" tone="neutral" />
              {/if}
              {#if group.destinationIds.length === 0}
                <StatusBadge label="Sin destinos (422)" tone="warn" />
              {/if}
            </div>
            <div class="cluster-row">
              <button
                type="button"
                class="btn btn-sm"
                onclick={() => openEditCategory(group.category, group.destinationIds)}
              >
                Editar destinos
              </button>
              {#if !isDefault || group.destinationIds.length > 0}
                <button
                  type="button"
                  class="btn btn-danger btn-sm"
                  onclick={() => { deleteError = ''; deleteCatTarget = group; }}
                >
                  {isDefault ? 'Vaciar' : 'Quitar'}
                </button>
              {/if}
            </div>
          </div>

          {#if group.destinationIds.length === 0}
            <p class="small muted">
              {isDefault
                ? 'Aún no hay destinos para mensajes sin categoría.'
                : 'Esta categoría no tiene destinos asignados.'}
            </p>
          {:else}
            <ul class="dest-chip-list">
              {#each group.destinationIds as destId (destId)}
                {@const dest = destById.get(destId)}
                <li class="dest-chip">
                  {#if dest}
                    <span class="wrap-anywhere">{dest.name}</span>
                    <span class="small muted">{DESTINATION_TYPES[dest.type] ?? dest.type}</span>
                    {#if !dest.enabled}
                      <StatusBadge label="Deshabilitado" tone="warn" />
                    {/if}
                  {:else}
                    <span class="muted mono">{destId}</span>
                    <StatusBadge label="No disponible" tone="error" />
                  {/if}
                </li>
              {/each}
            </ul>
          {/if}
        </article>
      {/each}
    </div>
  {/if}
</div>

<Modal
  open={modalOpen}
  title={editingExisting ? `Editar rutas: ${formCategory === '' ? 'Por defecto' : formCategory}` : 'Nueva categoría'}
  onClose={() => { if (!saving) modalOpen = false; }}
>
  <form id="route-form" class="form-grid" novalidate onsubmit={submitCategory}>
    {#if formError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{formError}</div></div>
    {/if}

    {#if !editingExisting}
      <div class="field">
        <label for="route-category">Categoría</label>
        <input
          id="route-category"
          type="text"
          class="mono"
          maxlength="64"
          placeholder="alertas"
          bind:value={formCategory}
          aria-invalid={Boolean(categoryError)}
          aria-describedby="route-category-help"
        />
        <p id="route-category-help" class={categoryError ? 'field-error' : 'field-hint'}>
          {categoryError || 'Hasta 64 caracteres, sin espacios al inicio ni al final. Déjalo vacío para «Por defecto».'}
        </p>
      </div>
    {/if}

    <div class="field">
      <span class="field-label">Destinos</span>
      <div class="dest-checklist">
        {#each destinations as dest (dest.id)}
          <label class="checkbox-row dest-check-item">
            <input
              type="checkbox"
              checked={formDestIds.has(dest.id)}
              onchange={() => toggleDest(dest.id)}
            />
            <span>
              <strong class="wrap-anywhere">{dest.name}</strong>
              <span class="small muted"> · {DESTINATION_TYPES[dest.type] ?? dest.type}</span>
              {#if !dest.enabled}
                <span class="small muted"> · deshabilitado</span>
              {/if}
            </span>
          </label>
        {/each}
      </div>
      <p class="field-hint">
        Se guardarán exactamente los destinos marcados. Si no marcas ninguno, la categoría se quita.
      </p>
    </div>
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={saving} onclick={() => (modalOpen = false)}>Cancelar</button>
    <button type="submit" form="route-form" class="btn btn-primary" disabled={saving}>
      {saving ? 'Guardando…' : 'Guardar rutas'}
    </button>
  {/snippet}
</Modal>

<ConfirmDialog
  open={Boolean(deleteCatTarget)}
  title={deleteCatTarget?.category === '' ? 'Vaciar ruta Por defecto' : 'Quitar categoría'}
  itemName={deleteCatTarget?.category === '' ? 'Por defecto' : deleteCatTarget?.category ?? ''}
  consequence="Los mensajes que lleguen con esta categoría recibirán 422 hasta que vuelvas a asignar un destino."
  confirmLabel={deleteCatTarget?.category === '' ? 'Vaciar ruta' : 'Quitar categoría'}
  busy={deleteBusy}
  error={deleteError}
  onConfirm={confirmDeleteCategory}
  onCancel={() => (deleteCatTarget = null)}
/>

<style>
  .dest-chip-list {
    list-style: none;
    padding: 0;
    display: flex;
    flex-wrap: wrap;
    gap: 0.45rem;
  }

  .dest-chip {
    display: inline-flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.35rem;
    padding: 0.3rem 0.6rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--surface-subtle);
    font-size: 0.88rem;
  }

  .dest-checklist {
    display: flex;
    flex-direction: column;
    gap: 0.25rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 0.4rem 0.65rem;
    max-height: 260px;
    overflow-y: auto;
  }

  .dest-check-item {
    min-height: 40px;
  }
</style>
