const armed = new WeakMap<HTMLElement, () => void>();
const nativeTabs = new WeakSet<Event>();

/** Cancels a pending exit when its editor is destroyed or replaced. */
export function cancelListTabExit(target: HTMLElement | null): void {
  if (target !== null) armed.get(target)?.();
}

/** Whether this key arms the keyboard exit: Control+M, with no Alt, Meta or Shift. */
export function armsListTabExit(
  event: Pick<KeyboardEvent, "altKey" | "ctrlKey" | "key" | "metaKey" | "shiftKey">
): boolean {
  return (
    event.ctrlKey &&
    !event.altKey &&
    !event.metaKey &&
    !event.shiftKey &&
    event.key.toLowerCase() === "m"
  );
}

/** Allows only the next non-modifier key, if it is Tab, to use native focus movement. */
export function armListTabExit(target: HTMLElement): void {
  cancelListTabExit(target);
  const document = target.ownerDocument;
  const window = document.defaultView;
  const cancel = () => {
    document.removeEventListener("keydown", nextKey, true);
    target.removeEventListener("blur", cancel);
    window?.removeEventListener("blur", cancel);
    armed.delete(target);
  };
  const nextKey = (event: KeyboardEvent) => {
    if (
      event.key === "Shift" ||
      event.key === "Control" ||
      event.key === "Alt" ||
      event.key === "Meta" ||
      event.key === "AltGraph"
    )
      return;
    cancel();
    if (
      event.key === "Tab" &&
      !event.altKey &&
      !event.ctrlKey &&
      !event.metaKey &&
      !event.isComposing &&
      event.keyCode !== 229 &&
      target.isConnected &&
      document.activeElement === target
    )
      nativeTabs.add(event);
  };
  armed.set(target, cancel);
  // Capture sees a key even when a reference picker or a later editor keymap takes it.
  document.addEventListener("keydown", nextKey, true);
  target.addEventListener("blur", cancel);
  window?.addEventListener("blur", cancel);
}

/** Whether this native key event is the one-shot keyboard exit. */
export function isListTabExit(event: Event): boolean {
  return nativeTabs.has(event);
}
