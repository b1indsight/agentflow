import type { ReactNode } from "react";
import { Button } from "./components/ui/button";

export function WorkspaceDialogHeader({
  title,
  headingId,
  children,
  closeLabel,
  closeContent = <kbd>Esc</kbd>,
  disabled,
  onClose,
}: {
  title: string;
  headingId: string;
  children: ReactNode;
  closeLabel: string;
  closeContent?: ReactNode;
  disabled?: boolean;
  onClose: () => void;
}) {
  return (
    <header className="workspace-dialog-header">
      <h2 id={headingId}>{title}</h2>
      <span aria-hidden="true">/</span>
      {children}
      <Button
        type="button"
        className="btn workspace-dialog-close"
        aria-label={closeLabel}
        title={closeLabel}
        disabled={disabled}
        onClick={onClose}
      >
        {closeContent}
      </Button>
    </header>
  );
}
