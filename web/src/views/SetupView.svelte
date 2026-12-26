<script>
  import Icon from '../components/Icon.svelte';
  import CopyField from '../components/CopyField.svelte';
  import { ApiError } from '../lib/api.js';
  import {
    normalizeSetupCode,
    validateInviteCode,
    validateNodeId,
    validateNodeUrl,
    validatePassword,
    validateSetupCode,
    validateUsername,
  } from '../lib/validation.js';

  /**
   * @type {{
   *   api: ReturnType<typeof import('../lib/api.js').createApiClient>,
   *   onClusterCreated: (session: { username: string, node_id: string }) => void,
   *   onJoined: (nodeId: string) => void,
   * }}
   */
  let { api, onClusterCreated, onJoined } = $props();

  /** @type {'create' | 'join'} */
  let mode = $state('create');
  let code = $state('');
  let username = $state('');
  let password = $state('');
  let nodeId = $state('n1');
  let url = $state('');
  let invite = $state('');

  /** @type {Record<string, string>} */
  let fieldErrors = $state({});
  let formError = $state('');
  let busy = $state(false);

  /** @type {{ node_id: string, username: string, key_file: { name: string, content: string } } | null} */
  let created = $state(null);
  let keySaved = $state(false);
  let downloaded = $state(false);

  /** @type {{ node_id: string, nodes: string[] } | null} */
  let joined = $state(null);

  /** @param {SubmitEvent} event */
  async function handleSubmit(event) {
    event.preventDefault();
    formError = '';
    /** @type {Record<string, string>} */
    const nextErrors = {};

    const codeErr = validateSetupCode(code);
    if (codeErr) nextErrors.code = codeErr;

    if (mode === 'create') {
      const userErr = validateUsername(username);
      if (userErr) nextErrors.username = userErr;
      const passErr = validatePassword(password);
      if (passErr) nextErrors.password = passErr;
      const idErr = validateNodeId(nodeId);
      if (idErr) nextErrors.node_id = idErr;
      const urlErr = validateNodeUrl(url, false);
      if (urlErr) nextErrors.url = urlErr;
    } else {
      const invErr = validateInviteCode(invite);
      if (invErr) nextErrors.invite = invErr;
    }

    fieldErrors = nextErrors;
    if (Object.keys(nextErrors).length > 0) return;

    busy = true;
    try {
      const normalizedCode = normalizeSetupCode(code);
      const payload =
        mode === 'create'
          ? {
              code: normalizedCode,
              mode: 'create',
              username: username.trim(),
              password,
              node_id: nodeId.trim(),
              url: url.trim() ? url.trim() : null,
            }
          : {
              code: normalizedCode,
              mode: 'join',
              invite: invite.trim(),
            };

      const result = await api.post('/api/setup', payload);
      if (mode === 'create') {
        created = result;
      } else {
        joined = result;
      }
    } catch (err) {
      if (err instanceof ApiError) {
        if (err.field) {
          fieldErrors = { [err.field]: err.message };
        } else {
          formError = err.message;
        }
      } else {
        formError = 'No se pudo completar la configuración. Inténtalo de nuevo.';
      }
    } finally {
      busy = false;
    }
  }

  function downloadKey() {
    if (!created) return;
    const blob = new Blob([created.key_file.content], { type: 'application/json;charset=utf-8' });
    const href = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = href;
    link.download = created.key_file.name;
    document.body.appendChild(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(href), 1000);
    downloaded = true;
  }

  function finishCreate() {
    if (!created || !keySaved) return;
    onClusterCreated({ username: created.username, node_id: created.node_id });
  }
</script>

<main class="auth-page">
  <section class="panel auth-card" aria-labelledby="setup-title">
    <div class="brand brand-flush">
      <span class="brand-mark" aria-hidden="true">H</span>
      <div class="brand-text">
        <span class="brand-name">HeraldMesh</span>
        <span class="brand-node">Configuración inicial</span>
      </div>
    </div>

    {#if created}
      <h1 id="setup-title">Guarda la copia de la clave</h1>
      <p>
        El clúster quedó creado en el nodo <strong class="mono">{created.node_id}</strong>. Descarga el archivo
        <code class="mono">{created.key_file.name}</code> y guárdalo en un lugar seguro: solo se muestra en este paso.
      </p>

      <div class="alert alert-warn" role="note">
        <div class="alert-body">
          Sin esta clave no podrás recuperar secretos ni mensajes si se pierde el archivo del servidor.
        </div>
      </div>

      <button type="button" class="btn btn-primary" onclick={downloadKey}>
        <Icon name="download" size={16} />
        <span>{downloaded ? 'Volver a descargar clave' : 'Descargar copia de la clave'}</span>
      </button>

      <details class="panel panel-pad">
        <summary class="small summary-toggle">Ver o copiar contenido de la clave</summary>
        <div class="mt-md">
          <CopyField value={created.key_file.content} multiline buttonLabel="Copiar clave" />
        </div>
      </details>

      <label class="checkbox-row">
        <input type="checkbox" bind:checked={keySaved} />
        <span>Ya guardé la copia de la clave en un lugar seguro.</span>
      </label>

      <button type="button" class="btn btn-primary" disabled={!keySaved} onclick={finishCreate}>
        Entrar al panel
      </button>
    {:else if joined}
      <h1 id="setup-title">Nodo unido al clúster</h1>
      <p>
        Este nodo quedó registrado como <strong class="mono">{joined.node_id}</strong> y ya se unió a:
        <span class="mono">{joined.nodes.join(', ')}</span>.
      </p>
      <p class="muted">
        Ahora inicia sesión con el usuario administrador del clúster. Los demás nodos se enterarán sin reiniciar.
      </p>
      <button type="button" class="btn btn-primary" onclick={() => onJoined(joined.node_id)}>
        Ir al inicio de sesión
      </button>
    {:else}
      <div class="stack-sm">
        <h1 id="setup-title">Asistente inicial</h1>
        <p class="muted">
          Para proteger el primer arranque, introduce el código de un solo uso que aparece en el log del servicio:
        </p>
        <pre class="code-block">docker compose logs heraldmesh</pre>
      </div>

      <div class="mode-switch" role="group" aria-label="Modo de configuración">
        <button
          type="button"
          aria-pressed={mode === 'create'}
          class="mode-option"
          class:active={mode === 'create'}
          onclick={() => { mode = 'create'; fieldErrors = {}; formError = ''; }}
        >
          Crear un clúster
        </button>
        <button
          type="button"
          aria-pressed={mode === 'join'}
          class="mode-option"
          class:active={mode === 'join'}
          onclick={() => { mode = 'join'; fieldErrors = {}; formError = ''; }}
        >
          Unirse a un clúster
        </button>
      </div>

      {#if formError}
        <div class="alert alert-error" role="alert">
          <Icon name="error" size={16} />
          <div class="alert-body">{formError}</div>
        </div>
      {/if}

      <form class="form-grid" novalidate onsubmit={handleSubmit}>
        <div class="field">
          <label for="setup-code">Código del log</label>
          <input
            id="setup-code"
            type="text"
            class="mono"
            placeholder="ABCD-EFGH"
            autocomplete="one-time-code"
            bind:value={code}
            aria-invalid={Boolean(fieldErrors.code)}
            aria-describedby={fieldErrors.code ? 'setup-code-err' : undefined}
          />
          {#if fieldErrors.code}
            <p id="setup-code-err" class="field-error" role="alert">{fieldErrors.code}</p>
          {/if}
        </div>

        {#if mode === 'create'}
          <div class="form-row-2">
            <div class="field">
              <label for="setup-user">Usuario administrador</label>
              <input
                id="setup-user"
                type="text"
                autocomplete="username"
                bind:value={username}
                aria-invalid={Boolean(fieldErrors.username)}
                aria-describedby={fieldErrors.username ? 'setup-user-err' : undefined}
              />
              {#if fieldErrors.username}
                <p id="setup-user-err" class="field-error" role="alert">{fieldErrors.username}</p>
              {/if}
            </div>

            <div class="field">
              <label for="setup-node-id">Nombre del nodo</label>
              <input
                id="setup-node-id"
                type="text"
                class="mono"
                placeholder="n1"
                bind:value={nodeId}
                aria-invalid={Boolean(fieldErrors.node_id)}
                aria-describedby={fieldErrors.node_id ? 'setup-node-id-err' : undefined}
              />
              {#if fieldErrors.node_id}
                <p id="setup-node-id-err" class="field-error" role="alert">{fieldErrors.node_id}</p>
              {/if}
            </div>
          </div>

          <div class="field">
            <label for="setup-password">Contraseña</label>
            <input
              id="setup-password"
              type="password"
              autocomplete="new-password"
              bind:value={password}
              aria-invalid={Boolean(fieldErrors.password)}
              aria-describedby="setup-password-help"
            />
            <p id="setup-password-help" class={fieldErrors.password ? 'field-error' : 'field-hint'}>
              {fieldErrors.password || 'Entre 12 y 128 caracteres.'}
            </p>
          </div>

          <div class="field">
            <label for="setup-url">Dirección pública (opcional)</label>
            <input
              id="setup-url"
              type="url"
              placeholder="https://n1.tudominio.com"
              bind:value={url}
              aria-invalid={Boolean(fieldErrors.url)}
              aria-describedby="setup-url-help"
            />
            <p id="setup-url-help" class={fieldErrors.url ? 'field-error' : 'field-hint'}>
              {fieldErrors.url || 'Solo necesaria si añadirás más nodos. Puedes ponerla más tarde en Clúster.'}
            </p>
          </div>
        {:else}
          <div class="field">
            <label for="setup-invite">Código de invitación</label>
            <textarea
              id="setup-invite"
              class="mono"
              rows="3"
              placeholder="hm1_…"
              bind:value={invite}
              aria-invalid={Boolean(fieldErrors.invite)}
              aria-describedby="setup-invite-help"
            ></textarea>
            <p id="setup-invite-help" class={fieldErrors.invite ? 'field-error' : 'field-hint'}>
              {fieldErrors.invite || 'Genera este código desde «Agregar nodo» en el panel del nodo existente. Caduca a los 15 minutos.'}
            </p>
          </div>
        {/if}

        <button type="submit" class="btn btn-primary" disabled={busy}>
          {#if busy}
            {mode === 'create' ? 'Creando clúster…' : 'Uniéndose al clúster…'}
          {:else}
            {mode === 'create' ? 'Crear clúster y continuar' : 'Unir este nodo'}
          {/if}
        </button>
      </form>
    {/if}
  </section>
</main>

<style>
  .mode-switch {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 0.25rem;
    padding: 0.25rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--surface-subtle);
  }

  .mode-option {
    min-height: 40px;
    padding: 0.4rem 0.7rem;
    border: 1px solid transparent;
    border-radius: 3px;
    background: transparent;
    color: var(--text-muted);
    font-family: inherit;
    font-size: 0.9rem;
    font-weight: 550;
    cursor: pointer;
  }

  .mode-option:hover {
    color: var(--text);
  }

  .mode-option.active {
    background: var(--surface);
    border-color: var(--accent);
    color: var(--accent-soft-text);
    font-weight: 650;
  }

  @media (max-width: 420px) {
    .mode-switch {
      grid-template-columns: minmax(0, 1fr);
    }
  }
</style>
