<script>
  import Icon from '../components/Icon.svelte';
  import { ApiError } from '../lib/api.js';

  /**
   * @type {{
   *   api: ReturnType<typeof import('../lib/api.js').createApiClient>,
   *   knownNodeId?: string | null,
   *   onLoggedIn: (session: { username: string, node_id: string }) => void,
   * }}
   */
  let { api, knownNodeId = null, onLoggedIn } = $props();

  let username = $state('');
  let password = $state('');
  let formError = $state('');
  let busy = $state(false);

  /** @param {SubmitEvent} event */
  async function handleSubmit(event) {
    event.preventDefault();
    formError = '';

    if (!username.trim() || !password) {
      formError = 'Escribe tu usuario y contraseña para entrar.';
      return;
    }

    busy = true;
    try {
      const session = await api.post('/api/login', {
        username: username.trim(),
        password,
      });
      onLoggedIn(session);
    } catch (err) {
      if (err instanceof ApiError) {
        formError = err.message;
      } else {
        formError = 'No se pudo iniciar sesión. Inténtalo de nuevo.';
      }
    } finally {
      busy = false;
    }
  }
</script>

<main class="auth-page">
  <section class="panel auth-card" aria-labelledby="login-title">
    <div class="brand brand-flush">
      <span class="brand-mark" aria-hidden="true">H</span>
      <div class="brand-text">
        <span class="brand-name">HeraldMesh</span>
        {#if knownNodeId}
          <span class="brand-node">Nodo <strong class="mono">{knownNodeId}</strong></span>
        {:else}
          <span class="brand-node">Panel de administración</span>
        {/if}
      </div>
    </div>

    <div class="stack-sm">
      <h1 id="login-title">Iniciar sesión</h1>
      <p class="muted">Usa la cuenta administradora del clúster.</p>
    </div>

    {#if formError}
      <div class="alert alert-error" role="alert">
        <Icon name="error" size={16} />
        <div class="alert-body">{formError}</div>
      </div>
    {/if}

    <form class="form-grid" novalidate onsubmit={handleSubmit}>
      <div class="field">
        <label for="login-username">Usuario</label>
        <input
          id="login-username"
          type="text"
          autocomplete="username"
          bind:value={username}
          required
        />
      </div>

      <div class="field">
        <label for="login-password">Contraseña</label>
        <input
          id="login-password"
          type="password"
          autocomplete="current-password"
          bind:value={password}
          required
        />
      </div>

      <button type="submit" class="btn btn-primary" disabled={busy}>
        {busy ? 'Entrando…' : 'Entrar'}
      </button>
    </form>
  </section>
</main>
