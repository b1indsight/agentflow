import {
  useEffect,
  useId,
  useRef,
  useState,
  type KeyboardEvent,
  type RefObject,
} from "react";
import { Search } from "lucide-react";
import { createPortal } from "react-dom";
import { Input } from "./components/ui/input";
import { WorkspaceDialogHeader } from "./WorkspaceDialogHeader";

type Field = HTMLInputElement | HTMLSelectElement;
export type SettingsDestination = { index: number; field?: Field };
type Match = SettingsDestination & { name: string };

/** Search the mounted editors, including hidden categories and late-loading workers. */
export function SettingsSearch({
  sections,
  main,
  onSelect,
}: {
  sections: { key: string; name: string }[];
  main: RefObject<HTMLElement | null>;
  onSelect: (destination: SettingsDestination) => void;
}) {
  const id = useId();
  const dialog = useRef<HTMLDialogElement>(null);
  const input = useRef<HTMLInputElement>(null);
  const [matches, setMatches] = useState<Match[]>([]);
  const [active, setActive] = useState(0);

  // A new query can leave the first result above a previously scrolled list.
  useEffect(() => {
    document
      .getElementById(`${id}-${active}`)
      ?.scrollIntoView({ block: "nearest" });
  }, [id, matches, active]);

  function search(value: string) {
    const query = value.trim().toLowerCase();
    const results: Match[] = [];
    sections.forEach(({ key, name }, index) => {
      const category: Match = { index, name };
      if (name.toLowerCase().includes(query)) results.push(category);
      if (!query) return;
      const fields = main.current?.querySelectorAll<Field>(
        `[data-panel="${key}"] :is(input, select)`,
      );
      for (const field of fields ?? []) {
        const label =
          field.getAttribute("aria-label") ?? field.labels?.[0]?.textContent;
        if (!label?.toLowerCase().includes(query)) continue;
        // Skill repository has one control named exactly like its category.
        if (label === name) category.field = field;
        else results.push({ index, name: label, field });
      }
    });
    setMatches(results);
    setActive(0);
  }

  function choose({ index, field }: Match) {
    dialog.current?.close();
    onSelect({ index, field });
  }

  function handleKey(event: KeyboardEvent<HTMLInputElement>) {
    if (event.nativeEvent.isComposing || event.keyCode === 229) return;
    if (event.key === "Escape") {
      // A search input would otherwise clear its text before dismissing the dialog.
      event.preventDefault();
      dialog.current?.close();
    } else if (event.key === "Enter" && matches.length) {
      // Focus can move to a select before Enter dispatches its default form submission.
      event.preventDefault();
      choose(matches[active]);
    } else if (
      matches.length &&
      (event.key === "ArrowDown" || event.key === "ArrowUp")
    ) {
      event.preventDefault();
      const step = event.key === "ArrowDown" ? 1 : -1;
      setActive((active + step + matches.length) % matches.length);
    }
  }

  return (
    <>
      <button
        className="btn ghost settings-search"
        aria-label="搜索设置"
        title="搜索设置"
        onClick={() => {
          if (input.current) input.current.value = "";
          search("");
          dialog.current?.showModal();
        }}
      >
        <Search />
      </button>
      {/* The rail can disappear at the mobile breakpoint while the dialog is open. */}
      {createPortal(
        <dialog
          ref={dialog}
          className="workspace-dialog search-dialog settings-search-dialog"
          aria-labelledby={id}
          onClick={(event) => {
            if (event.target === event.currentTarget)
              event.currentTarget.close();
          }}
        >
          <WorkspaceDialogHeader
            title="搜索设置"
            headingId={id}
            closeLabel="关闭搜索"
            onClose={() => dialog.current?.close()}
          >
            <div className="query-field">
              <Input
                ref={input}
                type="search"
                aria-label="搜索设置"
                placeholder="输入设置项名称…"
                aria-controls={`${id}-list`}
                aria-activedescendant={
                  matches.length ? `${id}-${active}` : undefined
                }
                className="query-input"
                onChange={(event) => search(event.currentTarget.value)}
                onKeyDown={handleKey}
              />
            </div>
          </WorkspaceDialogHeader>
          <div
            className="query-suggestions"
            id={`${id}-list`}
            role="listbox"
            aria-label="设置搜索结果"
          >
            {matches.map((match, index) => (
              <div
                key={match.field?.id ?? sections[match.index].key}
                id={`${id}-${index}`}
                className="query-option"
                role="option"
                aria-selected={index === active}
                onClick={() => choose(match)}
              >
                <span>{match.name}</span>
                {match.name !== sections[match.index].name && (
                  <span className="query-option-description">
                    {sections[match.index].name}
                  </span>
                )}
              </div>
            ))}
          </div>
          {!matches.length && (
            <div role="status" className="query-empty">
              未找到设置项
            </div>
          )}
        </dialog>,
        document.body,
      )}
    </>
  );
}
