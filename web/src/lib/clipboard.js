/**
 * Copia texto al portapapeles. Si no está disponible (por ejemplo, HTTP fuera de localhost),
 * selecciona el texto en el elemento indicado y lo avisa.
 * @param {string} text
 * @param {HTMLElement | HTMLInputElement | HTMLTextAreaElement | null} [targetEl]
 * @returns {Promise<{ copied: boolean, selected: boolean, message: string }>}
 */
export async function copyText(text, targetEl = null) {
  if (globalThis.navigator?.clipboard?.writeText && globalThis.isSecureContext !== false) {
    try {
      await globalThis.navigator.clipboard.writeText(text);
      return {
        copied: true,
        selected: false,
        message: 'Copiado al portapapeles.',
      };
    } catch {
      // Continuar al respaldo con selección manual.
    }
  }

  const selected = selectElementText(targetEl);
  return {
    copied: false,
    selected,
    message: selected
      ? 'El portapapeles no está disponible en esta dirección. El texto quedó seleccionado: pulsa Ctrl+C (o Cmd+C) para copiarlo.'
      : 'El portapapeles no está disponible en esta dirección. Selecciona el texto manualmente y cópialo.',
  };
}

/**
 * @param {HTMLElement | HTMLInputElement | HTMLTextAreaElement | null} el
 * @returns {boolean}
 */
export function selectElementText(el) {
  if (!el || typeof globalThis.getSelection !== 'function') return false;
  try {
    if (el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) {
      el.focus();
      el.select();
      return true;
    }
    const selection = globalThis.getSelection();
    if (!selection) return false;
    const range = document.createRange();
    range.selectNodeContents(el);
    selection.removeAllRanges();
    selection.addRange(range);
    return true;
  } catch {
    return false;
  }
}
