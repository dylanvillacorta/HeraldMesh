<script>
  /**
   * @type {{
   *   title: string,
   *   description: string,
   *   actionLabel?: string,
   *   onAction?: () => void,
   *   secondaryText?: string,
   * }}
   */
  let { title, description, actionLabel, onAction, secondaryText } = $props();
</script>

<div class="panel empty-state">
  <h2>{title}</h2>
  <p class="muted empty-desc">{description}</p>
  {#if secondaryText}
    <p class="small muted empty-desc">{secondaryText}</p>
  {/if}
  {#if actionLabel && onAction}
    <div class="empty-actions">
      <button type="button" class="btn btn-primary" onclick={onAction}>{actionLabel}</button>
    </div>
  {/if}
</div>

<style>
  .empty-state {
    padding: 2rem 1.25rem;
    text-align: center;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 0.55rem;
  }

  .empty-desc {
    max-width: 52ch;
  }

  .empty-actions {
    margin-top: 0.4rem;
  }
</style>
