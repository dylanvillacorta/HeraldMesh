<script>
  import Modal from './Modal.svelte';

  /**
   * @type {{
   *   open: boolean,
   *   title: string,
   *   itemName: string,
   *   consequence: string,
   *   extraNote?: string | null,
   *   confirmLabel: string,
   *   busy?: boolean,
   *   error?: string | null,
   *   onConfirm: () => void,
   *   onCancel: () => void,
   * }}
   */
  let {
    open,
    title,
    itemName,
    consequence,
    extraNote = null,
    confirmLabel,
    busy = false,
    error = null,
    onConfirm,
    onCancel,
  } = $props();
</script>

<Modal {open} {title} onClose={() => { if (!busy) onCancel(); }}>
  <div class="stack">
    <p>
      Vas a realizar esta acción sobre <strong class="wrap-anywhere">{itemName}</strong>.
    </p>
    <p class="muted">{consequence}</p>
    {#if extraNote}
      <div class="alert alert-warn" role="note">
        <div class="alert-body">{extraNote}</div>
      </div>
    {/if}
    {#if error}
      <div class="alert alert-error" role="alert">
        <div class="alert-body">{error}</div>
      </div>
    {/if}
  </div>
  {#snippet footer()}
    <button type="button" class="btn" disabled={busy} onclick={onCancel}>Cancelar</button>
    <button type="button" class="btn btn-danger-solid" disabled={busy} onclick={onConfirm}>
      {busy ? 'Procesando…' : confirmLabel}
    </button>
  {/snippet}
</Modal>
