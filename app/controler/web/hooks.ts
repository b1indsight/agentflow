import { useEffect, useRef, type DependencyList, type RefObject } from "react";

export const errorMessage = (error: unknown, fallback: string) =>
  error instanceof Error ? error.message : fallback;

/** Tracks whether the component is mounted across async continuations. */
export function useMountedRef() {
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  return mounted;
}

/** Runs an effect-scoped async task whose AbortSignal cancels on rerun or unmount. */
export function useAbortableEffect(
  effect: (signal: AbortSignal) => unknown,
  deps: DependencyList,
) {
  useEffect(() => {
    const controller = new AbortController();
    void effect(controller.signal);
    return () => controller.abort();
  }, deps);
}

/** Observes a sentinel inside the nearest scroll root and invokes onVisible on intersection. */
export function useScrollSentinel(
  target: RefObject<HTMLElement | null>,
  active: boolean,
  onVisible: () => void,
  deps: DependencyList,
  rootMargin?: string,
) {
  useEffect(() => {
    const node = target.current;
    if (!active || !node) return;
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (entry.isIntersecting) onVisible();
      },
      { root: node.closest("[data-scroll-root]"), rootMargin },
    );
    observer.observe(node);
    return () => observer.disconnect();
  }, deps);
}

/** Manages an imperative AbortController that aborts automatically on unmount. */
export function useAbortController() {
  const ref = useRef<AbortController | null>(null);
  const handle = useRef({
    get current() {
      return ref.current;
    },
    abort(clear = false) {
      ref.current?.abort();
      if (clear) ref.current = null;
    },
    next() {
      ref.current?.abort();
      return (ref.current = new AbortController());
    },
    start() {
      return (ref.current = new AbortController());
    },
    isCurrent: (c: AbortController) => ref.current === c,
    clear(c: AbortController) {
      if (ref.current !== c) return false;
      ref.current = null;
      return true;
    },
    async run<T>(
      task: (signal: AbortSignal) => Promise<T>,
      h: {
        supersede?: boolean;
        onSuccess?: (value: T) => void;
        onError?: (error: unknown) => void;
        onFinally?: (
          aborted: boolean,
          current: boolean,
          c: AbortController,
        ) => void;
      } = {},
    ) {
      const c = h.supersede === false ? this.start() : this.next();
      try {
        const value = await task(c.signal);
        if (!c.signal.aborted) h.onSuccess?.(value);
        return value;
      } catch (error) {
        if (!c.signal.aborted) h.onError?.(error);
        return undefined;
      } finally {
        h.onFinally?.(c.signal.aborted, this.isCurrent(c), c);
      }
    },
  });
  useEffect(() => () => ref.current?.abort(), []);
  return handle.current;
}
