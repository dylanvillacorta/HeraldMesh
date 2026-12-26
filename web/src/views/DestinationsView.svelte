<script>
  import { onMount } from 'svelte';
  import Icon from '../components/Icon.svelte';
  import StatusBadge from '../components/StatusBadge.svelte';
  import RelativeTime from '../components/RelativeTime.svelte';
  import Modal from '../components/Modal.svelte';
  import ConfirmDialog from '../components/ConfirmDialog.svelte';
  import EmptyState from '../components/EmptyState.svelte';
  import { ApiError } from '../lib/api.js';
  import { DESTINATION_TYPES, EMAIL_SECURITY_LABELS } from '../lib/constants.js';
  import { formatDuration } from '../lib/format.js';
  import { parseRecipientList, validateDestination } from '../lib/validation.js';

  /** @type {{ api: ReturnType<typeof import('../lib/api.js').createApiClient> }} */
  let { api } = $props();

  let destinations = $state([]);
  let loading = $state(true);
  let loadError = $state('');
  let feedback = $state('');
  let nowMs = $state(Date.now());

  /** @type {Record<string, { ok: boolean, duration_ms: number, error: string | null, kind: string | null }>} */
  let testResults = $state({});
  let testingIds = $state(new Set());
  let togglingIds = $state(new Set());

  // Modal crear/editar
  let modalOpen = $state(false);
  let editing = $state(null);
  let formType = $state('telegram');
  let formName = $state('');

  // Telegram
  let tgChatId = $state('');
  let tgBotToken = $state('');

  // Email
  let emHost = $state('');
  let emPort = $state('587');
  let emSecurity = $state('starttls');
  let emUsername = $state('');
  let emPassword = $state('');
  let emFrom = $state('');
  let emFromName = $state('');
  let emTo = $state('');

  /** @type {Record<string, string>} */
  let fieldErrors = $state({});
  let formError = $state('');
  let saving = $state(false);

  // Confirmar borrado
  let deleteTarget = $state(null);
  let deleteBusy = $state(false);
  let deleteError = $state('');

  async function loadDestinations() {
    loadError = '';
    try {
      const data = await api.get('/api/destinations');
      destinations = data.destinations ?? [];
      nowMs = Date.now();
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudieron cargar los destinos.';
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    loadDestinations();
  });

  function openCreate() {
    editing = null;
    formType = 'telegram';
    formName = '';
    tgChatId = '';
    tgBotToken = '';
    emHost = '';
    emPort = '587';
    emSecurity = 'starttls';
    emUsername = '';
    emPassword = '';
    emFrom = '';
    emFromName = '';
    emTo = '';
    fieldErrors = {};
    formError = '';
    modalOpen = true;
  }

  function openEdit(dest) {
    editing = dest;
    formType = dest.type;
    formName = dest.name;
    tgChatId = dest.config?.chat_id ?? '';
    tgBotToken = '';
    emHost = dest.config?.host ?? '';
    emPort = String(dest.config?.port ?? 587);
    emSecurity = dest.config?.security ?? 'starttls';
    emUsername = dest.config?.username ?? '';
    emPassword = '';
    emFrom = dest.config?.from ?? '';
    emFromName = dest.config?.from_name ?? '';
    emTo = Array.isArray(dest.config?.to) ? dest.config.to.join(', ') : '';
    fieldErrors = {};
    formError = '';
    modalOpen = true;
  }

  async function submitDestination(event) {
    event.preventDefault();
    formError = '';

    const config =
      formType === 'telegram'
        ? { chat_id: tgChatId.trim() }
        : {
            host: emHost.trim(),
            port: Number(emPort),
            security: emSecurity,
            username: emUsername.trim(),
            from: emFrom.trim(),
            from_name: emFromName.trim(),
            to: parseRecipientList(emTo),
          };

    const secrets =
      formType === 'telegram'
        ? { bot_token: tgBotToken.trim() }
        : { password: emPassword };

    const errors = validateDestination(
      { name: formName, type: formType, config, secrets },
      Boolean(editing),
      { hasExistingPassword: Boolean(editing?.secrets?.password?.set) }
    );
    fieldErrors = errors;
    if (Object.keys(errors).length > 0) return;

    /** @type {Record<string, any>} */
    const body = {
      name: formName.trim(),
      config,
    };

    if (editing) {
      /** @type {Record<string, string>} */
      const patchSecrets = {};
      if (formType === 'telegram' && tgBotToken.trim()) {
        patchSecrets.bot_token = tgBotToken.trim();
      }
      if (formType === 'email' && emPassword) {
        patchSecrets.password = emPassword;
      }
      if (Object.keys(patchSecrets).length > 0) {
        body.secrets = patchSecrets;
      }
    } else {
      body.type = formType;
      body.secrets =
        formType === 'telegram'
          ? { bot_token: tgBotToken.trim() }
          : emPassword
            ? { password: emPassword }
            : {};
    }

    saving = true;
    try {
      if (editing) {
        await api.patch(`/api/destinations/${editing.id}`, body);
        feedback = `Destino «${formName.trim()}» actualizado.`;
      } else {
        await api.post('/api/destinations', body);
        feedback = `Destino «${formName.trim()}» creado.`;
      }
      modalOpen = false;
      await loadDestinations();
    } catch (err) {
      if (err instanceof ApiError && err.field) {
        fieldErrors = { [err.field]: err.message };
      } else {
        formError = err instanceof ApiError ? err.message : 'No se pudo guardar el destino.';
      }
    } finally {
      saving = false;
    }
  }

  async function toggleEnabled(dest) {
    const next = new Set(togglingIds);
    next.add(dest.id);
    togglingIds = next;
    feedback = '';
    loadError = '';
    try {
      await api.patch(`/api/destinations/${dest.id}`, { enabled: !dest.enabled });
      feedback = dest.enabled
        ? `Destino «${dest.name}» deshabilitado.`
        : `Destino «${dest.name}» habilitado.`;
      await loadDestinations();
    } catch (err) {
      loadError = err instanceof ApiError ? err.message : 'No se pudo actualizar el destino.';
    } finally {
      const done = new Set(togglingIds);
      done.delete(dest.id);
      togglingIds = done;
    }
  }

  async function sendTest(dest) {
    const next = new Set(testingIds);
    next.add(dest.id);
    testingIds = next;
    try {
      const res = await api.post(`/api/destinations/${dest.id}/test`);
      testResults = { ...testResults, [dest.id]: res };
    } catch (err) {
      testResults = {
        ...testResults,
        [dest.id]: {
          ok: false,
          duration_ms: 0,
          error: err instanceof ApiError ? err.message : 'No se pudo enviar la prueba.',
          kind: 'temporary',
        },
      };
    } finally {
      const done = new Set(testingIds);
      done.delete(dest.id);
      testingIds = done;
    }
  }

  async function confirmDelete() {
    if (!deleteTarget) return;
    deleteBusy = true;
    deleteError = '';
    try {
      await api.del(`/api/destinations/${deleteTarget.id}`);
      feedback = `Destino «${deleteTarget.name}» borrado.`;
      deleteTarget = null;
      await loadDestinations();
    } catch (err) {
      deleteError = err instanceof ApiError ? err.message : 'No se pudo borrar el destino.';
    } finally {
      deleteBusy = false;
    }
  }
</script>

<div class="stack">
  <div class="section-header">
    <div class="section-title">
      <h1>Destinos</h1>
      <p class="muted small">Canales donde se entregan las notificaciones: Telegram y correo SMTP.</p>
    </div>
    <div class="section-actions">
      <button type="button" class="btn btn-primary" onclick={openCreate}>
        <Icon name="plus" size={16} />
        <span>Nuevo destino</span>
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
      <button type="button" class="btn btn-sm" onclick={loadDestinations}>Reintentar</button>
    </div>
  {/if}

  {#if loading}
    <p class="muted">Cargando destinos…</p>
  {:else if destinations.length === 0}
    <EmptyState
      title="Aún no hay destinos"
      description="Un destino es el lugar real donde llegan las alertas: un chat de Telegram o una cuenta de correo por SMTP."
      secondaryText="Este es el primer paso recomendado. Luego podrás crear clientes, generar tokens y conectar todo en Rutas."
      actionLabel="Crear primer destino"
      onAction={openCreate}
    />
  {:else}
    <div class="dest-list">
      {#each destinations as dest (dest.id)}
        {@const result = testResults[dest.id]}
        <article class="panel panel-pad stack-sm">
          <div class="dest-row">
            <div class="stack-sm min-w-0">
              <div class="cluster-row">
                <h2 class="wrap-anywhere">{dest.name}</h2>
                <StatusBadge
                  label={DESTINATION_TYPES[dest.type] ?? dest.type}
                  tone="neutral"
                  icon={dest.type === 'telegram' ? 'destinations' : 'messages'}
                />
                <StatusBadge
                  label={dest.enabled ? 'Habilitado' : 'Deshabilitado'}
                  tone={dest.enabled ? 'ok' : 'warn'}
                />
              </div>
              <p class="small muted wrap-anywhere">
                {#if dest.type === 'telegram'}
                  Chat: <code class="mono">{dest.config?.chat_id}</code> · Token:
                  {#if dest.secrets?.bot_token?.set}
                    puesto{#if dest.secrets.bot_token.hint}{' '}(termina en <code class="mono">{dest.secrets.bot_token.hint}</code>){/if}
                  {:else}
                    sin configurar
                  {/if}
                {:else}
                  SMTP: <code class="mono">{dest.config?.host}:{dest.config?.port}</code> · {EMAIL_SECURITY_LABELS[dest.config?.security] ?? dest.config?.security} · De
                  <span class="mono">{dest.config?.from}</span> · Para:
                  {(dest.config?.to ?? []).join(', ')} · Contraseña:
                  {dest.secrets?.password?.set ? 'puesta' : 'sin contraseña'}
                {/if}
              </p>
              <p class="small muted">
                ID <code class="mono">{dest.id}</code> · Actualizado <RelativeTime iso={dest.updated_at} {nowMs} /> por
                <code class="mono">{dest.updated_by}</code>
              </p>
            </div>

            <div class="dest-actions">
              <button
                type="button"
                class="btn btn-sm"
                disabled={testingIds.has(dest.id)}
                onclick={() => sendTest(dest)}
              >
                {testingIds.has(dest.id) ? 'Enviando prueba…' : 'Enviar prueba'}
              </button>
              <button type="button" class="btn btn-sm" onclick={() => openEdit(dest)}>Editar</button>
              <button
                type="button"
                class="btn btn-sm"
                disabled={togglingIds.has(dest.id)}
                onclick={() => toggleEnabled(dest)}
              >
                {dest.enabled ? 'Deshabilitar' : 'Habilitar'}
              </button>
              <button
                type="button"
                class="btn btn-danger btn-sm"
                onclick={() => { deleteError = ''; deleteTarget = dest; }}
              >
                Borrar
              </button>
            </div>
          </div>

          {#if result}
            <div
              class={`alert ${result.ok ? 'alert-ok' : 'alert-error'}`}
              role="status"
              aria-live="polite"
            >
              <Icon name={result.ok ? 'ok' : 'error'} size={16} />
              <div class="alert-body">
                {#if result.ok}
                  Prueba enviada en {formatDuration(result.duration_ms)}.
                {:else}
                  <strong>Falló la prueba</strong>{#if result.kind === 'permanent'}{' '}(error definitivo){:else if result.kind === 'temporary'}{' '}(error temporal){/if}{#if result.duration_ms}{' · '}{formatDuration(result.duration_ms)}{/if}: {result.error || 'Sin detalle.'}
                {/if}
              </div>
            </div>
          {/if}
        </article>
      {/each}
    </div>
  {/if}
</div>

<Modal
  open={modalOpen}
  title={editing ? `Editar destino: ${editing.name}` : 'Nuevo destino'}
  wide
  onClose={() => { if (!saving) modalOpen = false; }}
>
  <form id="destination-form" class="form-grid" novalidate onsubmit={submitDestination}>
    {#if formError}
      <div class="alert alert-error" role="alert"><div class="alert-body">{formError}</div></div>
    {/if}

    <div class="form-row-2">
      <div class="field">
        <label for="dest-name">Nombre</label>
        <input
          id="dest-name"
          type="text"
          maxlength="80"
          placeholder="Guardia principal"
          bind:value={formName}
          aria-invalid={Boolean(fieldErrors.name)}
          aria-describedby={fieldErrors.name ? 'dest-name-err' : undefined}
        />
        {#if fieldErrors.name}
          <p id="dest-name-err" class="field-error" role="alert">{fieldErrors.name}</p>
        {/if}
      </div>

      <div class="field">
        <label for="dest-type">Tipo</label>
        <select id="dest-type" bind:value={formType} disabled={Boolean(editing)}>
          <option value="telegram">Telegram</option>
          <option value="email">Correo (SMTP)</option>
        </select>
        {#if editing}
          <p class="field-hint">El tipo no se puede cambiar una vez creado.</p>
        {/if}
      </div>
    </div>

    {#if formType === 'telegram'}
      <div class="field">
        <label for="tg-chat-id">ID del chat o canal</label>
        <input
          id="tg-chat-id"
          type="text"
          autocomplete="off"
          class="mono"
          placeholder="-1001234567890 o @canal"
          bind:value={tgChatId}
          aria-invalid={Boolean(fieldErrors['config.chat_id'])}
          aria-describedby="tg-chat-id-help"
        />
        <p id="tg-chat-id-help" class={fieldErrors['config.chat_id'] ? 'field-error' : 'field-hint'}>
          {fieldErrors['config.chat_id'] || 'Admite número de chat, @canal o <chat>:<tema>.'}
        </p>
      </div>

      <div class="field">
        <label for="tg-bot-token">Token del bot</label>
        <input
          id="tg-bot-token"
          type="password"
          class="mono"
          autocomplete="new-password"
          placeholder={editing?.secrets?.bot_token?.set ? 'Puesto — déjalo vacío para conservarlo' : '123456:ABC-DEF…'}
          bind:value={tgBotToken}
          aria-invalid={Boolean(fieldErrors['secrets.bot_token'])}
          aria-describedby="tg-bot-token-help"
        />
        <p id="tg-bot-token-help" class={fieldErrors['secrets.bot_token'] ? 'field-error' : 'field-hint'}>
          {#if fieldErrors['secrets.bot_token']}
            {fieldErrors['secrets.bot_token']}
          {:else if editing?.secrets?.bot_token?.set}
            Secreto puesto{#if editing.secrets.bot_token.hint}{' '}(termina en <code class="mono">{editing.secrets.bot_token.hint}</code>){/if}. Déjalo vacío para mantener el actual.
          {:else}
            El token que entrega @BotFather. Nunca se volverá a mostrar completo.
          {/if}
        </p>
      </div>
    {:else}
      <div class="form-row-2">
        <div class="field">
          <label for="em-host">Servidor SMTP</label>
          <input
            id="em-host"
            type="text"
            placeholder="smtp.ejemplo.com"
            bind:value={emHost}
            aria-invalid={Boolean(fieldErrors['config.host'])}
            aria-describedby={fieldErrors['config.host'] ? 'em-host-err' : undefined}
          />
          {#if fieldErrors['config.host']}
            <p id="em-host-err" class="field-error" role="alert">{fieldErrors['config.host']}</p>
          {/if}
        </div>

        <div class="field">
          <label for="em-port">Puerto</label>
          <input
            id="em-port"
            type="number"
            min="1"
            max="65535"
            bind:value={emPort}
            aria-invalid={Boolean(fieldErrors['config.port'])}
            aria-describedby={fieldErrors['config.port'] ? 'em-port-err' : undefined}
          />
          {#if fieldErrors['config.port']}
            <p id="em-port-err" class="field-error" role="alert">{fieldErrors['config.port']}</p>
          {/if}
        </div>
      </div>

      <div class="form-row-2">
        <div class="field">
          <label for="em-security">Cifrado</label>
          <select
            id="em-security"
            bind:value={emSecurity}
            aria-invalid={Boolean(fieldErrors['config.security'])}
            aria-describedby={fieldErrors['config.security'] ? 'em-security-err' : undefined}
          >
            <option value="tls">TLS directo (465)</option>
            <option value="starttls">STARTTLS obligatorio (587)</option>
            <option value="none">Sin cifrado (solo local)</option>
          </select>
          {#if fieldErrors['config.security']}
            <p id="em-security-err" class="field-error" role="alert">{fieldErrors['config.security']}</p>
          {/if}
        </div>

        <div class="field">
          <label for="em-user">Usuario SMTP (opcional)</label>
          <input id="em-user" type="text" autocomplete="off" bind:value={emUsername} />
        </div>
      </div>

      <div class="field">
        <label for="em-pass">Contraseña SMTP</label>
        <input
          id="em-pass"
          type="password"
          autocomplete="new-password"
          placeholder={editing?.secrets?.password?.set ? 'Puesta — déjala vacía para conservarla' : 'Opcional si el servidor no la pide'}
          bind:value={emPassword}
        />
        {#if editing?.secrets?.password?.set}
          <p class="field-hint">Contraseña guardada. Déjala vacía para conservar la actual.</p>
        {/if}
      </div>

      <div class="form-row-2">
        <div class="field">
          <label for="em-from">Correo remitente</label>
          <input
            id="em-from"
            type="email"
            placeholder="alertas@tudominio.com"
            bind:value={emFrom}
            aria-invalid={Boolean(fieldErrors['config.from'])}
            aria-describedby={fieldErrors['config.from'] ? 'em-from-err' : undefined}
          />
          {#if fieldErrors['config.from']}
            <p id="em-from-err" class="field-error" role="alert">{fieldErrors['config.from']}</p>
          {/if}
        </div>

        <div class="field">
          <label for="em-from-name">Nombre remitente (opcional)</label>
          <input id="em-from-name" type="text" placeholder="HeraldMesh" bind:value={emFromName} />
        </div>
      </div>

      <div class="field">
        <label for="em-to">Destinatarios</label>
        <textarea
          id="em-to"
          rows="2"
          placeholder="equipo@tudominio.com, guardia@tudominio.com"
          bind:value={emTo}
          aria-invalid={Boolean(fieldErrors['config.to'])}
          aria-describedby="em-to-help"
        ></textarea>
        <p id="em-to-help" class={fieldErrors['config.to'] ? 'field-error' : 'field-hint'}>
          {fieldErrors['config.to'] || 'De 1 a 20 direcciones separadas por comas o saltos de línea.'}
        </p>
      </div>
    {/if}
  </form>
  {#snippet footer()}
    <button type="button" class="btn" disabled={saving} onclick={() => (modalOpen = false)}>Cancelar</button>
    <button type="submit" form="destination-form" class="btn btn-primary" disabled={saving}>
      {saving ? 'Guardando…' : editing ? 'Guardar cambios' : 'Crear destino'}
    </button>
  {/snippet}
</Modal>

<ConfirmDialog
  open={Boolean(deleteTarget)}
  title="Borrar destino"
  itemName={deleteTarget?.name ?? ''}
  consequence="Esta acción no se puede deshacer. Se quitará el destino de todas las rutas que lo usaban y los envíos pendientes hacia él quedarán fallidos."
  confirmLabel="Borrar destino"
  busy={deleteBusy}
  error={deleteError}
  onConfirm={confirmDelete}
  onCancel={() => (deleteTarget = null)}
/>

<style>
  .dest-list {
    display: flex;
    flex-direction: column;
    gap: 0.75rem;
  }

  .dest-row {
    display: grid;
    grid-template-columns: minmax(0, 1fr) auto;
    align-items: start;
    gap: 0.75rem 1rem;
  }

  .dest-actions {
    display: flex;
    flex-wrap: nowrap;
    align-items: center;
    gap: 0.4rem;
  }

  @media (max-width: 900px) {
    .dest-row {
      grid-template-columns: minmax(0, 1fr);
    }

    .dest-actions {
      flex-wrap: wrap;
      gap: 0.5rem;
    }
  }
</style>
