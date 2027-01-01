import { useCallback, useEffect, useRef, useState } from "react";

/** Exclude closed details descendants even when the browser retains their layout rectangles. */
export function focusableControls(container: HTMLElement | null | undefined) {
  return [
    ...(container?.querySelectorAll<HTMLElement>(
      "button:not(:disabled),summary,a[href],input:not(:disabled),[tabindex='0']:not(:disabled)",
    ) ?? []),
  ].filter((control) => control.checkVisibility({ checkVisibilityCSS: true }));
}

/** Trap keyboard focus in the open rail and restore it on dismissal. */
export function useMobileRail() {
  const [nav, setNav] = useState(false);
  const rail = useRef<HTMLElement>(null);
  const returnFocus = useRef<HTMLElement>(null);

  function openNav(trigger: HTMLElement) {
    returnFocus.current = trigger;
    setNav(true);
  }

  const closeNav = useCallback((destination?: HTMLElement | null) => {
    if (destination) returnFocus.current = destination;
    setNav(false);
  }, []);

  useEffect(() => {
    if (!nav) return;
    const desktop = matchMedia("(min-width: 761px)");
    const close = () => closeNav();
    desktop.addEventListener("change", close);
    focusableControls(rail.current)[0]?.focus();
    const key = (e: globalThis.KeyboardEvent) => {
      if (e.defaultPrevented || document.querySelector("dialog:modal")) return;
      if (e.key === "Escape") closeNav();
      if (e.key === "Tab") {
        const controls = focusableControls(rail.current),
          index = controls.findIndex((x) => x === document.activeElement);
        if (
          (e.shiftKey && index <= 0) ||
          (!e.shiftKey && index === controls.length - 1)
        ) {
          e.preventDefault();
          (e.shiftKey ? controls.at(-1) : controls[0])?.focus();
        }
      }
    };
    addEventListener("keydown", key);
    return () => {
      removeEventListener("keydown", key);
      desktop.removeEventListener("change", close);
      returnFocus.current?.focus();
    };
  }, [nav, closeNav]);
  return { nav, openNav, closeNav, rail };
}
