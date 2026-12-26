<script>
  import { onMount } from 'svelte';
  import Icon from './components/Icon.svelte';
  import SetupView from './views/SetupView.svelte';
  import LoginView from './views/LoginView.svelte';
  import MessagesView from './views/MessagesView.svelte';
  import ClientsView from './views/ClientsView.svelte';
  import DestinationsView from './views/DestinationsView.svelte';
  import RoutesView from './views/RoutesView.svelte';
  import ClusterView from './views/ClusterView.svelte';
  import { ApiError, createApiClient } from './lib/api.js';
  import { parseHash, viewHref } from './lib/router.js';

  const NAV_ITEMS = [
    { id: 'mensajes', label: 'Mensajes', icon: 'messages' },
    { id: 'clientes', label: 'Clientes', icon: 'clients' },
    { id: 'destinos', label: 'Destinos', icon: 'destinations' },
    { id: 'rutas', label: 'Rutas', icon: 'routes' },
    { id: 'cluster', label: 'Clúster', icon: 'cluster' },
  ];

  /** @type {'loading' | 'setup' | 'login' | 'app' | 'error'} */
  let phase = $state('loading');
  let session = $state(null);
  let knownNodeId = $state(null);
  let networkError = $state('');
  let logoutError = $state('');
  let bootError = $state('');
  let currentView = $state(parseHash(window.location.hash));
  let loggingOut = $state(false);

  const api = createApiClient({
    onUnauthorized: () => {
      session = null;
      logoutError = '';
      if (phase === 'app') {
        phase = 'login';
      }
    },
    onNotConfigured: () => {
      session = null;
      phase = 'setup';
    },
    onNetworkError: (err) => {
      networkError = err.message;
    },
    onNetworkRecovered: () => {
      if (networkError) networkError = '';
    },
  });

  async function bootstrap() {
    phase = 'loading';
    bootError = '';
    networkError = '';
    try {
      const setup = await api.get('/api/setup');
      if (!setup?.configured) {
        phase = 'setup';
        return;
      }
      try {
        const s = await api.get('/api/session', { suppressUnauthorized: true });
        session = s;
        knownNodeId = s?.node_id ?? null;
        phase = 'app';
        if (!window.location.hash) {
          window.location.hash = viewHref('mensajes');
        }
      } catch (err) {
        if (err instanceof ApiError && err.status === 401) {
          phase = 'login';
        } else {
          throw err;
        }
      }
    } catch (err) {
      bootError = err instanceof ApiError ? err.message : 'No se pudo conectar con HeraldMesh.';
      phase = 'error';
    }
  }

  /** @param {'mensajes' | 'clientes' | 'destinos' | 'rutas' | 'cluster'} view */
  function navigate(view) {
    currentView = view;
    if (window.location.hash !== viewHref(view)) {
      window.location.hash = viewHref(view);
    }
  }

  async function logout() {
    if (loggingOut) return;
    loggingOut = true;
    logoutError = '';
    try {
      await api.post('/api/logout');
      session = null;
      phase = 'login';
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        session = null;
        phase = 'login';
      } else {
        const detail = err instanceof ApiError ? err.message : 'Error inesperado al cerrar la sesión.';
        logoutError = `No se pudo cerrar la sesión; sigues dentro del panel. ${detail}`;
      }
    } finally {
      loggingOut = false;
    }
  }

  onMount(() => {
    const onHashChange = () => {
      currentView = parseHash(window.location.hash);
    };
    window.addEventListener('hashchange', onHashChange);
    bootstrap();
    return () => window.removeEventListener('hashchange', onHashChange);
  });
</script>

{#if phase === 'loading'}
  <main class="auth-page">
    <div class="panel auth-card" role="status">
      <p class="muted">Cargando HeraldMesh…</p>
    </div>
  </main>
{:else if phase === 'error'}
  <main class="auth-page">
    <div class="panel auth-card">
      <h1>No se pudo abrir el panel</h1>
      <div class="alert alert-error" role="alert">
        <Icon name="error" size={16} />
        <div class="alert-body">{bootError}</div>
      </div>
      <button type="button" class="btn btn-primary" onclick={bootstrap}>Reintentar</button>
    </div>
  </main>
{:else if phase === 'setup'}
  <SetupView
    {api}
    onClusterCreated={(s) => {
      session = s;
      knownNodeId = s.node_id;
      phase = 'app';
      navigate('destinos');
    }}
    onJoined={(nid) => {
      knownNodeId = nid;
      phase = 'login';
    }}
  />
{:else if phase === 'login'}
  <LoginView
    {api}
    {knownNodeId}
    onLoggedIn={(s) => {
      session = s;
      knownNodeId = s.node_id;
      phase = 'app';
      if (!window.location.hash) navigate('mensajes');
    }}
  />
{:else}
  <div class="app-shell">
    <!-- Navegación lateral (escritorio) -->
    <aside class="sidebar" aria-label="Menú principal">
      <div class="brand">
        <span class="brand-mark" aria-hidden="true">H</span>
        <div class="brand-text">
          <span class="brand-name">HeraldMesh</span>
          <span class="brand-node">Nodo {session?.node_id ?? '—'}</span>
        </div>
      </div>

      <nav aria-label="Secciones">
        <ul class="nav-list">
          {#each NAV_ITEMS as item (item.id)}
            <li>
              <a
                href={viewHref(item.id)}
                class="nav-link"
                aria-current={currentView === item.id ? 'page' : undefined}
              >
                <Icon name={item.icon} size={17} />
                <span>{item.label}</span>
              </a>
            </li>
          {/each}
        </ul>
      </nav>

      <div class="sidebar-footer">
        <span class="sidebar-user">{session?.username ?? ''}</span>
        <button type="button" class="btn btn-ghost btn-sm" disabled={loggingOut} onclick={logout}>
          <Icon name="logout" size={16} />
          <span>{loggingOut ? 'Saliendo…' : 'Cerrar sesión'}</span>
        </button>
      </div>
    </aside>

    <!-- Barra superior (móvil / estrecho) -->
    <header class="topbar-mobile">
      <div class="topbar-mobile-head">
        <div class="brand brand-flush">
          <span class="brand-mark" aria-hidden="true">H</span>
          <div class="brand-text">
            <span class="brand-name">HeraldMesh</span>
            <span class="brand-node">Nodo {session?.node_id ?? '—'} · {session?.username ?? ''}</span>
          </div>
        </div>
        <button type="button" class="btn btn-ghost btn-sm" aria-label="Cerrar sesión" disabled={loggingOut} onclick={logout}>
          <Icon name="logout" size={17} />
        </button>
      </div>
      <nav class="topbar-mobile-nav" aria-label="Secciones">
        {#each NAV_ITEMS as item (item.id)}
          <a
            href={viewHref(item.id)}
            class="nav-link"
            aria-current={currentView === item.id ? 'page' : undefined}
          >
            <Icon name={item.icon} size={15} />
            <span>{item.label}</span>
          </a>
        {/each}
      </nav>
    </header>

    <div class="main-area">
      {#if networkError && !logoutError}
        <div class="global-banner">
          <div class="alert alert-error" role="alert">
            <Icon name="error" size={16} />
            <div class="alert-body">{networkError}</div>
            <button type="button" class="btn btn-sm" onclick={() => window.location.reload()}>
              Reintentar
            </button>
          </div>
        </div>
      {/if}

      {#if logoutError}
        <div class="global-banner">
          <div class="alert alert-error" role="alert">
            <Icon name="error" size={16} />
            <div class="alert-body">{logoutError}</div>
            <button type="button" class="btn btn-sm" disabled={loggingOut} onclick={logout}>
              {loggingOut ? 'Saliendo…' : 'Reintentar'}
            </button>
          </div>
        </div>
      {/if}

      <main class="content">
        {#if currentView === 'mensajes'}
          <MessagesView {api} onNavigate={navigate} />
        {:else if currentView === 'clientes'}
          <ClientsView {api} onNavigate={navigate} />
        {:else if currentView === 'destinos'}
          <DestinationsView {api} />
        {:else if currentView === 'rutas'}
          <RoutesView {api} onNavigate={navigate} />
        {:else if currentView === 'cluster'}
          <ClusterView {api} />
        {/if}
      </main>
    </div>
  </div>
{/if}
