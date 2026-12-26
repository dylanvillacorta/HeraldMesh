<script>
  import { onMount } from 'svelte';
  import Icon from './Icon.svelte';

  /**
   * @type {{
   *   open: boolean,
   *   title: string,
   *   wide?: boolean,
   *   onClose: () => void,
   *   children?: import('svelte').Snippet,
   *   footer?: import('svelte').Snippet,
   * }}
   */
  let { open, title, wide = false, onClose, children, footer } = $props();

  /** @type {HTMLDialogElement | undefined} */
  let dialogEl = $state();
  /** @type {HTMLElement | null} */
  let previousFocus = null;
  let titleId = $derived(`dlg-title-${title.toLowerCase().replace(/[^a-z0-9]+/g, '-')}`);

  $effect(() => {
    const el = dialogEl;
    if (!el) return;

    if (open && !el.open) {
      previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      el.showModal();
    } else if (!open && el.open) {
      el.close();
      restoreFocus();
    }
  });

  function restoreFocus() {
    if (previousFocus && previousFocus.isConnected) {
      previousFocus.focus();
    }
    previousFocus = null;
  }

  /** @param {Event} event */
  function handleCancel(event) {
    event.preventDefault();
    onClose();
  }

  /** @param {MouseEvent} event */
  function handleBackdropClick(event) {
    if (event.target === dialogEl) {
      onClose();
    }
  }

  onMount(() => {
    return () => {
      if (dialogEl?.open) {
        dialogEl.close();
      }
      restoreFocus();
    };
  });
</script>

<dialog
  bind:this={dialogEl}
  class="hm-dialog"
  class:wide
  aria-labelledby={titleId}
  oncancel={handleCancel}
  onclick={handleBackdropClick}
>
  <div class="dialog-inner">
    <div class="dialog-header">
      <h2 id={titleId}>{title}</h2>
      <button type="button" class="btn btn-ghost btn-sm" aria-label="Cerrar diálogo" onclick={onClose}>
        <Icon name="close" size={18} />
      </button>
    </div>
    <div class="dialog-body">
      {@render children?.()}
    </div>
    {#if footer}
      <div class="dialog-footer">
        {@render footer()}
      </div>
    {/if}
  </div>
</dialog>
