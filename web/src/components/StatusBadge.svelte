<script>
  import Icon from './Icon.svelte';

  /** @type {{ label: string, tone?: 'ok' | 'warn' | 'error' | 'neutral' }} */
  let { label, tone = 'neutral' } = $props();
</script>

<span class={`badge badge-${tone}`}>
  <Icon name={tone} size={13} />
  <span>{label}</span>
</span>
