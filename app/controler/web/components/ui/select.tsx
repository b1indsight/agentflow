import { createElement, type ComponentProps } from "react";
import { ChevronDown } from "lucide-react";

export function Select({ children, ...props }: ComponentProps<"select">) {
  return (
    <span className="console-select">
      <select {...props}>
        <button type="button">{createElement("selectedcontent")}</button>
        {children}
      </select>
      <ChevronDown aria-hidden="true" />
    </span>
  );
}
