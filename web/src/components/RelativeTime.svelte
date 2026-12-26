<script>
  import { formatExact, formatRelative } from '../lib/format.js';

  /** @type {{ iso: string | null | undefined, nowMs?: number, emptyText?: string }} */
  let { iso, nowMs = Date.now(), emptyText = 'nunca' } = $props();

  let exact = $derived(iso ? formatExact(iso) : emptyText);
  let relative = $derived(iso ? formatRelative(iso, nowMs) : emptyText);
</script>

{#if iso}
  <time class="tabular" datetime={iso} title={exact}>{relative}</time>
{:else}
  <span class="muted">{emptyText}</span>
{/if}
