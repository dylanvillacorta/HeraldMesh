<script>
  import { onMount } from 'svelte';
  import Icon from '../components/Icon.svelte';
  import StatusBadge from '../components/StatusBadge.svelte';
  import RelativeTime from '../components/RelativeTime.svelte';
  import Modal from '../components/Modal.svelte';
  import ConfirmDialog from '../components/ConfirmDialog.svelte';
  import CopyField from '../components/CopyField.svelte';
  import { ApiError } from '../lib/api.js';
  import {
    CLUSTER_STATE,
    CONFLICT_KIND_LABELS,
    NODE_STATUS,
    WARNING_TITLE,
  } from '../lib/constants.js';
  import { formatClockSkew, formatCountdown, formatNumber } from '../lib/format.js';
  import {
    validateHistoryDays,
    validateInviteCode,
    validateNodeId,
    validateNodeUrl,
  } from '../lib/validation.js';

  /** @type {{ api: ReturnType<typeof import('../lib/api.js').createApiClient> }} */
  let { api } = $props();

  let cluster = $state(null);
  let loading = $state(true);
  let loadError = $state('');
  let feedback = $state('');
  let manualRefreshing = $state(false);
  let nowMs = $state(Date.now());
  let clusterSeq = 0;

  // Configuración de historial (no se sobreescribe mientras el usuario edita)
  let historyDaysInput = $state('30');
  let historyDirty = $state(false);
  let historyError = $state('');
  let historySaving = $state(false);

  // Agregar nodo / invitación
  let inviteModalOpen = $state(false);
  let invNodeId = $state('');
  let invUrl = $state('');
  let invRejoin = $state(false);
  let invErrors = $state({});
  let invFormError = $state('');
  let invBusy = $state(false);
  let createdInvite = $state(null);

  // Editar nodo
  let editModalOpen = $state(false);
  let editingNode = $state(null);
  let editUrl = $state('');
  let editUrlError = $state('');
  let editFormError = $state('');
  let editBusy = $state(false);

  // Volver a unirse
  let rejoinModalOpen = $state(false);
  let rejoinInvite = $state('');
  let rejoinError = $state('');
  let rejoinFormError = $state('');
  let rejoinBusy = $state(false);

  // Quitar nodo / cancelar invitación
  let confirmState = $state(null);
  let confirmBusy = $state(false);
  let confirmError = $state('');

  let busyIds = $state(new Set());

  let selfNode = $derived(cluster?.nodes?.find((n) => n.self) ?? null);
  let showPrimaryRejoin = $derived(
    Boolean(
      cluster?.warnings?.some(
        (w) => w.code === 'rejoin_required' || w.code === 'node_unauthorized'
      )
    )
  );
  let clusterStateMeta = $derived(
    CLUSTER_STATE[cluster?.state] ?? { label: cluster?.state ?? '—', tone: 'neutral' }
  );

  async function loadCluster({ silent = false, manual = false } = {}) {
    const seq = ++clusterSeq;
    if (manual) {
      manualRefreshing = true;
    } else if (!silent) {
      loadError = '';
    }
    try {
      const data = await api.get('/api/cluster');
      if (seq !== clusterSeq) return;
      cluster = data;
      if (!historyDirty && data?.settings?.history_days !== undefined) {
        historyDaysInput = String(data.settings.history_days);
      }
      nowMs = Date.now();
      loadError = '';
    } catch (err) {
      if (seq !== clusterSeq) return;
      if (!silent) {
        loadError = err instanceof ApiError ? err.message : 'No se pudo cargar el estado del clúster.';
      }
    } finally {
      if (seq === clusterSeq) {
        loading = false;
        manualRefreshing = false;
      }
    }
  }

  onMount(() => {
    loadCluster();
    const refreshTimer = setInterval(() => {
      if (document.visibilityState !== 'visible') return;
      loadCluster({ silent: true });
    }, 5000);
    const clockTimer = setInterval(() => {
      nowMs = Date.now();
    }, 1000);
    return () => {
      clearInterval(refreshTimer);
      clearInterval(clockTimer);
    };
  });

  function setBusy(id, active) {
    const next = new Set(busyIds);
    if (active) next.add(id);
    else next.delete(id);
    busyIds = next;
  }

  function openInviteModal() {
    invNodeId = '';
    invUrl = '';
    invRejoin = false;
    invErrors = {};
    invFormError = '';
    createdInvite = null;
    inviteModalOpen = true;
  }

  async function submitInvite(event) {
    event.preventDefault();
    invFormError = '';
    /** @type {Record<string, string>} */
    const nextErrors = {};
    const idErr = validateNodeId(invNodeId);
    if (idErr) nextErrors.id = idErr;
    const urlErr = validateNodeUrl(invUrl, true);
    if (urlErr) nextErrors.url = urlErr;
    invErrors = nextErrors;
    if (Object.keys(nextErrors).length > 0) return;

    invBusy = true;
    try {
      createdInvite = await api.post('/api/cluster/nodes', {
        id: invNodeId.trim(),
        url: invUrl.trim(),
        rejoin: invRejoin,
      });
      await loadCluster({ silent: true });
    } catch (err) {
      if (err instanceof ApiError && err.field) {
        invErrors = { [err.field]: err.message };
      } else {
        invFormError = err instanceof ApiError ? err.message : 'No se pudo generar la invitación.';
      }
    } finally {
      invBusy = false;
    }
  }

  function openEditNode(node) {
    editingNode = node;
    editUrl = node.url ?? '';
    editUrlError = '';
    editFormError = '';
    editModalOpen = true;
  }

  async function submitEditNode(event) {
    event.preventDefault();
    if (!editingNode) return;
    editUrlError = '';
    editFormError = '';
    const errMsg = validateNodeUrl(editUrl, false);
    if (errMsg) {
      editUrlError = errMsg;
      return;
    }
    editBusy = true;
    try {
      await api.patch(`/api/cluster/nodes/${encodeURIComponent(editingNode.id)}`, {
        url: editUrl.trim() ? editUrl.trim() : null,
      });
      feedback = `Dirección del nodo ${editingNode.id} actualizada.`;
      editModalOpen = false;
      await loadCluster({ silent: true });
    } catch (err) {
      if (err instanceof ApiError && err.field === 'url') {
        editUrlError = err.message;
      } else {
        editFormError = err instanceof ApiError ? err.message : 'No se pudo actualizar el nodo.';
      }
    } finally {
      editBusy = false;
    }
  }

  async function toggleNodeEnabled(node) {
    setBusy(`node:${node.id}`, true);
    feedback = '';
    loadError = '';
    try {
      await api.patch(`/api/cluster/nodes/${encodeURIComponent(node.id)}`, {
        enabled: !node.enabled,
      });
      feedback = node.enabled
        ? `Nodo ${node.id} deshabilitado para mantenimiento. Sigue sincronizando configuración.`
        : `Nodo ${node.id} habilitado de nuevo.`;
      await loadCluster({ silent: true });
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudo cambiar el estado del nodo.';
    } finally {
      setBusy(`node:${node.id}`, false);
    }
  }

  function askRemoveNode(node) {
    confirmError = '';
    confirmState = {
      type: 'remove-node',
      title: 'Quitar nodo del clúster',
      itemName: node.id,
      consequence:
        'Al quitar este nodo se rotará la clave del clúster y se repartirá al resto. Si algún otro nodo está apagado durante la rotación, deberá volver a unirse con un código nuevo.',
      extraNote:
        'Si este nodo pudo quedar en manos ajenas, cambia también las credenciales de los destinos (tokens de bot y contraseñas SMTP) y revoca los tokens de cliente.',
      confirmLabel: 'Quitar nodo y rotar clave',
      node,
    };
  }

  function askCancelInvite(invite) {
    confirmError = '';
    confirmState = {
      type: 'cancel-invite',
      title: 'Cancelar invitación',
      itemName: invite.node_id,
      consequence: 'El código emitido para este nodo dejará de servir de inmediato.',
      confirmLabel: 'Cancelar invitación',
      invite,
    };
  }

  async function executeConfirm() {
    if (!confirmState) return;
    confirmBusy = true;
    confirmError = '';
    try {
      if (confirmState.type === 'remove-node') {
        await api.del(`/api/cluster/nodes/${encodeURIComponent(confirmState.node.id)}`);
        feedback = `Nodo ${confirmState.node.id} retirado. Se inició la rotación de clave del clúster.`;
      } else if (confirmState.type === 'cancel-invite') {
        await api.del(`/api/cluster/invites/${encodeURIComponent(confirmState.invite.node_id)}`);
        feedback = `Invitación para ${confirmState.invite.node_id} cancelada.`;
      }
      confirmState = null;
      await loadCluster({ silent: true });
    } catch (err) {
      confirmError = err instanceof ApiError ? err.message : 'No se pudo completar la acción.';
    } finally {
      confirmBusy = false;
    }
  }

  async function dismissConflict(id) {
    setBusy(`conflict:${id}`, true);
    try {
      await api.del(`/api/cluster/conflicts/${encodeURIComponent(id)}`);
      feedback = 'Registro de conflicto descartado.';
      await loadCluster({ silent: true });
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudo descartar el conflicto.';
    } finally {
      setBusy(`conflict:${id}`, false);
    }
  }

  async function submitRejoin(event) {
    event.preventDefault();
    rejoinError = '';
    rejoinFormError = '';
    const errMsg = validateInviteCode(rejoinInvite);
    if (errMsg) {
      rejoinError = errMsg;
      return;
    }
    rejoinBusy = true;
    try {
      const res = await api.post('/api/cluster/rejoin', { invite: rejoinInvite.trim() });
      feedback = `Nodo ${res.node_id} reunido al clúster (${res.nodes.join(', ')}).`;
      rejoinModalOpen = false;
      rejoinInvite = '';
      await loadCluster({ silent: true });
    } catch (err) {
      if (err instanceof ApiError && err.field === 'invite') {
        rejoinError = err.message;
      } else {
        rejoinFormError = err instanceof ApiError ? err.message : 'No se pudo volver a unir al clúster.';
      }
    } finally {
      rejoinBusy = false;
    }
  }

  async function submitHistorySettings(event) {
    event.preventDefault();
    historyError = '';
    const errMsg = validateHistoryDays(historyDaysInput);
    if (errMsg) {
      historyError = errMsg;
      return;
    }
    historySaving = true;
    try {
      const res = await api.put('/api/cluster/settings', { history_days: Number(historyDaysInput) });
      historyDaysInput = String(res.history_days);
      historyDirty = false;
      feedback = `Retención de historial guardada en ${res.history_days} días para este nodo.`;
      await loadCluster({ silent: true });
    } catch (err) {
      historyError = err instanceof ApiError ? err.message : 'No se pudo guardar el plazo del historial.';
    } finally {
      historySaving = false;
    }
  }
</script>

<div class="stack">
  <div class="section-header">
    <div class="section-title">
      <h1>Clúster</h1>
      <p class="muted small">
        {#if cluster}
          Nodo actual: <code class="mono">{cluster.self}</code> · Época <span class="tabular">{cluster.epoch}</span> · Clave <code class="mono">{cluster.key_id}</code>
        {:else}
          Estado de los nodos, invitaciones, conflictos y almacenamiento.
        {/if}
      </p>
    </div>
    <div class="section-actions">
      {#if showPrimaryRejoin}
        <button
          type="button"
          class="btn btn-warn"
          onclick={() => { rejoinInvite = ''; rejoinError = ''; rejoinFormError = ''; rejoinModalOpen = true; }}
        >
          Volver a unirse
        </button>
      {/if}
      <button type="button" class="btn btn-primary" onclick={openInviteModal}>
        <Icon name="plus" size={16} />
        <span>Agregar nodo</span>
      </button>
      <button type="button" class="btn btn-sm" disabled={manualRefreshing} onclick={() => loadCluster({ silent: true, manual: true })}>
        <Icon name="refresh" size={15} />
        <span>{manualRefreshing ? 'Actualizando…' : 'Actualizar'}</span>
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
      <button type="button" class="btn btn-sm" onclick={() => loadCluster()}>Reintentar</button>
    </div>
  {/if}

  {#if loading && !cluster}
    <p class="muted">Cargando estado del clúster…</p>
  {:else if cluster}
    <!-- Avisos -->
    {#if cluster.warnings && cluster.warnings.length > 0}
      <section class="stack-sm" aria-label="Avisos del clúster">
        {#each cluster.warnings as w, idx (`${w.code}-${w.node_id ?? ''}-${idx}`)}
          <div class={`alert ${w.severity === 'critical' ? 'alert-error' : 'alert-warn'}`} role="alert">
            <Icon name={w.severity === 'critical' ? 'error' : 'warn'} size={16} />
            <div class="alert-body">
              <strong>
                {WARNING_TITLE[w.code] ?? w.code}{#if w.node_id}{' '}({w.node_id}){/if}:
              </strong>
              {w.message}
              {#if w.code === 'no_public_url' && selfNode}
                <div class="mt-sm">
                  <button type="button" class="btn btn-sm" onclick={() => openEditNode(selfNode)}>
                    Poner dirección pública
                  </button>
                </div>
              {/if}
            </div>
          </div>
        {/each}
      </section>
    {/if}

    <!-- Rotación en curso -->
    {#if cluster.rotation}
      <div class="alert alert-warn" role="status">
        <Icon name="warn" size={16} />
        <div class="alert-body">
          <strong>Rotación de clave (época {cluster.rotation.epoch}).</strong>
          {#if cluster.rotation.pending.length > 0}
            Pendiente en: <span class="mono">{cluster.rotation.pending.join(', ')}</span>.
          {/if}
          {#if cluster.rotation.failed.length > 0}
            Sin confirmar (deben volver a unirse): <span class="mono">{cluster.rotation.failed.join(', ')}</span>.
          {/if}
        </div>
      </div>
    {/if}

    <!-- Resumen de estado, cola y disco -->
    <div class="metrics-grid">
      <div class="panel panel-pad stack-sm">
        <span class="metric-label">Estado de este nodo</span>
        <div>
          <StatusBadge label={clusterStateMeta.label} tone={clusterStateMeta.tone} />
        </div>
      </div>

      <div class="panel panel-pad stack-sm">
        <span class="metric-label">Disco</span>
        <div>
          {#if cluster.disk?.read_only}
            <StatusBadge label="Solo lectura" tone="warn" />
          {:else if cluster.disk?.ok}
            <StatusBadge label="Escritura correcta" tone="ok" />
          {:else}
            <StatusBadge label="Con error" tone="error" />
          {/if}
        </div>
        {#if cluster.disk?.error}
          <p class="small field-error">{cluster.disk.error}</p>
        {/if}
      </div>

      <div class="panel panel-pad stack-sm">
        <span class="metric-label">Cola en memoria</span>
        <p class="metric-value tabular">
          {formatNumber(cluster.queue?.owned ?? 0)} / {formatNumber(cluster.queue?.capacity ?? 10000)}
        </p>
        <p class="small muted tabular">
          Copias de otros nodos: {formatNumber(cluster.queue?.copies ?? 0)}
        </p>
      </div>
    </div>

    <!-- Nodos -->
    <section class="panel" aria-labelledby="nodes-heading">
      <div class="panel-pad panel-head">
        <h2 id="nodes-heading">Nodos ({cluster.nodes?.length ?? 0})</h2>
      </div>
      <div class="table-wrap">
        <table class="data-table">
          <thead>
            <tr>
              <th>Nodo</th>
              <th>Dirección</th>
              <th>Estado</th>
              <th>Último contacto</th>
              <th>Desvío de reloj</th>
              <th>Configuración</th>
              <th>Acciones</th>
            </tr>
          </thead>
          <tbody>
            {#each cluster.nodes ?? [] as node (node.id)}
              {@const nMeta = NODE_STATUS[node.status] ?? { label: node.status, tone: 'neutral' }}
              <tr>
                <td data-label="Nodo">
                  <div class="cluster-row">
                    <strong class="mono">{node.id}</strong>
                    {#if node.self}
                      <span class="badge">este nodo</span>
                    {/if}
                    {#if !node.enabled}
                      <StatusBadge label="Deshabilitado" tone="warn" />
                    {/if}
                  </div>
                </td>
                <td data-label="Dirección" class="wrap-cell node-url-cell">
                  {#if node.url}
                    <span class="mono small">{node.url}</span>
                  {:else}
                    <span class="muted small">Sin dirección</span>
                  {/if}
                </td>
                <td data-label="Estado">
                  <div>
                    <StatusBadge label={nMeta.label} tone={nMeta.tone} />
                    {#if node.last_error}
                      <p class="small field-error wrap-anywhere mt-xs">{node.last_error}</p>
                    {/if}
                  </div>
                </td>
                <td data-label="Último contacto">
                  {#if node.self}
                    <span class="muted small">Local</span>
                  {:else}
                    <RelativeTime iso={node.last_ok_at} {nowMs} emptyText="sin contacto" />
                  {/if}
                </td>
                <td data-label="Desvío de reloj" class="tabular">
                  {formatClockSkew(node.clock_skew_ms)}
                </td>
                <td data-label="Configuración">
                  <StatusBadge
                    label={node.config_in_sync ? 'Al día' : 'Atrasada'}
                    tone={node.config_in_sync ? 'ok' : 'warn'}
                  />
                </td>
                <td class="actions-cell">
                  <div class="node-actions">
                    <button type="button" class="btn btn-sm" onclick={() => openEditNode(node)}>
                      Dirección
                    </button>
                    <button
                      type="button"
                      class="btn btn-sm"
                      disabled={busyIds.has(`node:${node.id}`)}
                      onclick={() => toggleNodeEnabled(node)}
                    >
                      {node.enabled ? 'Deshabilitar' : 'Habilitar'}
                    </button>
                    {#if !node.self}
                      <button
                        type="button"
                        class="btn btn-danger btn-sm"
                        onclick={() => askRemoveNode(node)}
                      >
                        Quitar
                      </button>
                    {/if}
                  </div>
                </td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    </section>

    <!-- Invitaciones pendientes -->
    {#if cluster.invites && cluster.invites.length > 0}
      <section class="panel" aria-labelledby="invites-heading">
        <div class="panel-pad panel-head">
          <h2 id="invites-heading">Invitaciones activas ({cluster.invites.length})</h2>
        </div>
        <div class="table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Nodo</th>
                <th>Dirección</th>
                <th>Expira en</th>
                <th>Acciones</th>
              </tr>
            </thead>
            <tbody>
              {#each cluster.invites as inv (inv.node_id)}
                <tr>
                  <td data-label="Nodo"><code class="mono">{inv.node_id}</code></td>
                  <td data-label="Dirección" class="wrap-cell mono small">{inv.url}</td>
                  <td data-label="Expira en" class="tabular">
                    {formatCountdown(inv.expires_at, nowMs)}
                  </td>
                  <td class="actions-cell">
                    <button type="button" class="btn btn-danger btn-sm" onclick={() => askCancelInvite(inv)}>
                      Cancelar
                    </button>
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      </section>
    {/if}

    <!-- Cambios descartados (conflictos) -->
    {#if cluster.conflicts && cluster.conflicts.length > 0}
      <section class="panel" aria-labelledby="conflicts-heading">
        <div class="panel-pad panel-head">
          <h2 id="conflicts-heading">Cambios descartados ({cluster.conflicts.length})</h2>
          <p class="small muted">
            Se produjeron ediciones simultáneas. Gana la versión más alta (en empate, el ID de nodo mayor).
          </p>
        </div>
        <div class="stack panel-pad">
          {#each cluster.conflicts as conflict (conflict.id)}
            <article class="conflict-card">
              <div class="spread-row">
                <div class="cluster-row">
                  <StatusBadge label={CONFLICT_KIND_LABELS[conflict.kind] ?? conflict.kind} tone="warn" />
                  <strong class="wrap-anywhere">{conflict.name}</strong>
                </div>
                <button
                  type="button"
                  class="btn btn-sm"
                  disabled={busyIds.has(`conflict:${conflict.id}`)}
                  onclick={() => dismissConflict(conflict.id)}
                >
                  Descartar
                </button>
              </div>
              <p class="small muted">
                Ganó <code class="mono">{conflict.winner_node}</code> (v{conflict.winner_version}) frente a
                <code class="mono">{conflict.loser_node}</code> (v{conflict.loser_version}) ·
                <RelativeTime iso={conflict.detected_at} {nowMs} />
              </p>
              <pre class="code-block">{JSON.stringify(conflict.discarded, null, 2)}</pre>
            </article>
          {/each}
        </div>
      </section>
    {/if}

    <!-- Historial y opciones secundarias -->
    <div class="bottom-grid">
      <section class="panel panel-pad stack-sm" aria-labelledby="settings-heading">
        <h2 id="settings-heading">Historial en este nodo</h2>
        <p class="small muted">
          Días que se conservan los mensajes terminados (de 1 a 365). Este ajuste es local de cada nodo.
        </p>
        <form class="cluster-row align-start" novalidate onsubmit={submitHistorySettings}>
          <div class="field field-narrow">
            <label for="history-days" class="visually-hidden">Días de historial</label>
            <input
              id="history-days"
              type="number"
              min="1"
              max="365"
              step="1"
              bind:value={historyDaysInput}
              oninput={() => { historyDirty = true; historyError = ''; }}
              aria-invalid={Boolean(historyError)}
              aria-describedby={historyError ? 'history-days-err' : undefined}
            />
          </div>
          <button type="submit" class="btn btn-primary" disabled={historySaving}>
            {historySaving ? 'Guardando…' : 'Guardar días'}
          </button>
        </form>
        {#if historyError}
          <p id="history-days-err" class="field-error" role="alert">{historyError}</p>
        {/if}
      </section>

      <details class="panel panel-pad">
        <summary class="secondary-summary">Acciones avanzadas de nodo</summary>
        <div class="stack-sm mt-md">
          <p class="small muted">
            Si este nodo perdió sincronía tras una rotación de clave o fue readmitido con el mismo nombre, pega el nuevo código de invitación.
          </p>
          <div>
            <button
              type="button"
              class="btn btn-sm"
              onclick={() => { rejoinInvite = ''; rejoinError = ''; rejoinFormError = ''; rejoinModalOpen = true; }}
            >
              Volver a unirse
            </button>
          </div>
        </div>
      </details>
    </div>
  {/if}
</div>

<!-- Agregar nodo -->
<Modal
  open={inviteModalOpen}
  title={createdInvite ? `Invitación para ${createdInvite.node_id}` : 'Agregar nodo al clúster'}
  wide={Boolean(createdInvite)}
  onClose={() => { if (!invBusy) inviteModalOpen = false; }}
>
  {#if createdInvite}
    <div class="stack">
      <div class="alert alert-info" role="note">
        <div class="alert-body">
          Este código sirve una sola vez y caduca en <strong class="tabular">{formatCountdown(createdInvite.expires_at, nowMs)}</strong>.
          Pégalo en el asistente del nodo <code class="mono">{createdInvite.node_id}</code>.
        </div>
      </div>

      <CopyField label="Código de invitación" value={createdInvite.code} multiline buttonLabel="Copiar código" />

      <p class="small muted">
        El Tunnel de <code class="mono">{createdInvite.url}</code> debe estar funcionando. Recuerda actualizar también la
        lista de nodos del Worker en Cloudflare cuando termine de unirse.
      </p>
    </div>
  {:else}
    <form id="invite-form" class="form-grid" novalidate onsubmit={submitInvite}>
      {#if !selfNode?.url}
        <div class="alert alert-warn" role="note">
          <div class="alert-body">
            Este nodo aún no tiene dirección pública. Sin ella no puede invitar a otros nodos.
            <div class="mt-sm">
              <button
                type="button"
                class="btn btn-sm"
                onclick={() => {
                  inviteModalOpen = false;
                  if (selfNode) openEditNode(selfNode);
                }}
              >
                Poner dirección de {selfNode?.id ?? 'este nodo'}
              </button>
            </div>
          </div>
        </div>
      {/if}

      {#if invFormError}
        <div class="alert alert-error" role="alert"><div class="alert-body">{invFormError}</div></div>
      {/if}

      <div class="field">
        <label for="inv-node-id">Nombre del nodo nuevo</label>
        <input
          id="inv-node-id"
          type="text"
          class="mono"
          placeholder="n2"
          bind:value={invNodeId}
          aria-invalid={Boolean(invErrors.id)}
          aria-describedby="inv-node-id-help"
        />
        <p id="inv-node-id-help" class={invErrors.id ? 'field-error' : 'field-hint'}>
          {invErrors.id || 'De 1 a 32 caracteres: minúsculas, números y guiones.'}
        </p>
      </div>

      <div class="field">
        <label for="inv-url">Dirección pública del nodo</label>
        <input
          id="inv-url"
          type="url"
          placeholder="https://n2.tudominio.com"
          bind:value={invUrl}
          aria-invalid={Boolean(invErrors.url)}
          aria-describedby="inv-url-help"
        />
        <p id="inv-url-help" class={invErrors.url ? 'field-error' : 'field-hint'}>
          {invErrors.url || 'Usa https:// (o http:// solo en red local). Sin ruta ni parámetros.'}
        </p>
      </div>

      <label class="checkbox-row">
        <input type="checkbox" bind:checked={invRejoin} />
        <span>Es una readmisión (el nombre ya pertenece a un nodo existente que debe volver a unirse).</span>
      </label>
    </form>
  {/if}

  {#snippet footer()}
    {#if createdInvite}
      <button type="button" class="btn btn-primary" onclick={() => (inviteModalOpen = false)}>Cerrar</button>
    {:else}
      <button type="button" class="btn" disabled={invBusy} onclick={() => (inviteModalOpen = false)}>Cancelar</button>
      <button type="submit" form="invite-form" class="btn btn-primary" disabled={invBusy}>
        {invBusy ? 'Generando…' : 'Generar invitación'}
      </button>
    {/if}
  {/snippet}
</Modal>

<!-- Editar dirección -->
<Modal
  open={editModalOpen}
  title={`Editar dirección: ${editingNode?.id ?? ''}`}
  onClose={() => { if (!editBusy) editModalOpen = false; }}
>
  <form id="edit-node-form" class="form-grid" novalidate onsubmit={submitEditNode}>
    {#if editFormError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{editFormError}</div></div>
    {/if}
    <div class="field">
      <label for="edit-node-url">Dirección pública</label>
      <input
        id="edit-node-url"
        type="url"
        placeholder="https://n1.tudominio.com"
        bind:value={editUrl}
        aria-invalid={Boolean(editUrlError)}
        aria-describedby="edit-node-url-help"
      />
      <p id="edit-node-url-help" class={editUrlError ? 'field-error' : 'field-hint'}>
        {editUrlError || 'Usa https:// (o http:// solo hacia localhost, IP privada o un nombre sin puntos).'}
      </p>
    </div>
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={editBusy} onclick={() => (editModalOpen = false)}>Cancelar</button>
    <button type="submit" form="edit-node-form" class="btn btn-primary" disabled={editBusy}>
      {editBusy ? 'Guardando…' : 'Guardar dirección'}
    </button>
  {/snippet}
</Modal>

<!-- Volver a unirse -->
<Modal
  open={rejoinModalOpen}
  title="Volver a unirse al clúster"
  onClose={() => { if (!rejoinBusy) rejoinModalOpen = false; }}
>
  <form id="rejoin-form" class="form-grid" novalidate onsubmit={submitRejoin}>
    {#if rejoinFormError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{rejoinFormError}</div></div>
    {/if}
    <p class="small muted">
      Este nodo conservará sus mensajes locales y fusionará la configuración recibida con las reglas del clúster.
    </p>
    <div class="field">
      <label for="rejoin-code">Código de invitación</label>
      <textarea
        id="rejoin-code"
        class="mono"
        rows="3"
        placeholder="hm1_…"
        bind:value={rejoinInvite}
        aria-invalid={Boolean(rejoinError)}
        aria-describedby={rejoinError ? 'rejoin-code-err' : undefined}
      ></textarea>
      {#if rejoinError}
        <p id="rejoin-code-err" class="field-error" role="alert">{rejoinError}</p>
      {/if}
    </div>
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={rejoinBusy} onclick={() => (rejoinModalOpen = false)}>Cancelar</button>
    <button type="submit" form="rejoin-form" class="btn btn-primary" disabled={rejoinBusy}>
      {rejoinBusy ? 'Uniendo…' : 'Volver a unirse'}
    </button>
  {/snippet}
</Modal>

<ConfirmDialog
  open={Boolean(confirmState)}
  title={confirmState?.title ?? ''}
  itemName={confirmState?.itemName ?? ''}
  consequence={confirmState?.consequence ?? ''}
  extraNote={confirmState?.extraNote ?? null}
  confirmLabel={confirmState?.confirmLabel ?? 'Confirmar'}
  busy={confirmBusy}
  error={confirmError}
  onConfirm={executeConfirm}
  onCancel={() => (confirmState = null)}
/>

<style>
  .metrics-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 0.75rem;
  }

  @media (max-width: 720px) {
    .metrics-grid {
      grid-template-columns: minmax(0, 1fr);
    }
  }

  .metric-label {
    font-size: 0.78rem;
    font-weight: 600;
    color: var(--text-muted);
    text-transform: uppercase;
    letter-spacing: 0.03em;
  }

  .metric-value {
    font-size: 1.2rem;
    font-weight: 650;
  }

  .conflict-card {
    display: flex;
    flex-direction: column;
    gap: 0.45rem;
    padding: 0.75rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--surface-subtle);
  }

  .bottom-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 0.75rem;
    align-items: start;
  }

  @media (max-width: 780px) {
    .bottom-grid {
      grid-template-columns: minmax(0, 1fr);
    }
  }

  .secondary-summary {
    cursor: pointer;
    font-weight: 600;
    font-size: 0.95rem;
    min-height: 28px;
  }

  .node-actions {
    display: flex;
    flex-wrap: nowrap;
    align-items: center;
    gap: 0.35rem;
  }

  @media (min-width: 980px) {
    .node-url-cell {
      min-width: 175px;
    }
  }

  @media (max-width: 780px) {
    .node-actions {
      flex-wrap: wrap;
      gap: 0.5rem;
    }
  }
</style>
