<script>
  import Icon from './Icon.svelte';

  /** @type {{ label: string, tone?: 'ok' | 'warn' | 'error' | 'pending' | 'neutral', icon?: string | null }} */
  let { label, tone = 'neutral', icon = undefined } = $props();

  const DEFAULT_ICON = {
    ok: 'ok',
    warn: 'warn',
    error: 'error',
    pending: 'clock',
    neutral: null,
  };

  let resolvedIcon = $derived(icon === undefined ? DEFAULT_ICON[tone] ?? null : icon);
</script>

<span class={`badge badge-${tone}`}>
  {#if resolvedIcon}
    <Icon name={resolvedIcon} size={13} />
  {/if}
  <span>{label}</span>
</span>
