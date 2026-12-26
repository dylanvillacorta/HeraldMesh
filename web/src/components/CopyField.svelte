<script>
  import Icon from './Icon.svelte';
  import { copyText } from '../lib/clipboard.js';

  /**
   * @type {{
   *   value: string,
   *   label?: string,
   *   buttonLabel?: string,
   *   multiline?: boolean,
   * }}
   */
  let { value, label = '', buttonLabel = 'Copiar', multiline = false } = $props();

  /** @type {HTMLElement | undefined} */
  let textEl = $state();
  let statusMessage = $state('');
  let statusKind = $state('ok');

  $effect(() => {
    void value;
    statusMessage = '';
    statusKind = 'ok';
  });

  async function handleCopy() {
    const result = await copyText(value, textEl ?? null);
    statusMessage = result.message;
    statusKind = result.copied ? 'ok' : 'warn';
  }
</script>

<div class="stack-sm">
  {#if label}
    <span class="field-label">{label}</span>
  {/if}
  <div class="copy-row" class:multiline>
    {#if multiline}
      <pre bind:this={textEl} class="code-block copy-value">{value}</pre>
    {:else}
      <code bind:this={textEl} class="copy-single">{value}</code>
    {/if}
    <button type="button" class="btn btn-sm" onclick={handleCopy}>
      <Icon name="copy" size={15} />
      <span>{buttonLabel}</span>
    </button>
  </div>
  {#if statusMessage}
    <p class={statusKind === 'ok' ? 'field-hint' : 'field-error'} role="status" aria-live="polite">
      {statusMessage}
    </p>
  {/if}
</div>

<style>
  .copy-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.5rem;
  }

  .copy-row.multiline {
    flex-direction: column;
    align-items: stretch;
  }

  .copy-row.multiline button {
    align-self: flex-start;
  }

  .copy-single {
    flex: 1;
    min-width: 0;
    padding: 0.5rem 0.65rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--surface-subtle);
    color: var(--text);
    overflow-wrap: anywhere;
    user-select: all;
  }

  .copy-value {
    user-select: all;
  }
</style>
