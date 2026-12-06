import { createElement, type ComponentProps } from "react";
import { ChevronDown, type LucideIcon } from "lucide-react";

export function Select({
  children,
  leadingIcon: LeadingIcon,
  ...props
}: ComponentProps<"select"> & { leadingIcon?: LucideIcon }) {
  return (
    <span className="console-select">
      {LeadingIcon && (
        <LeadingIcon aria-hidden="true" className="select-leading-icon" />
      )}
      <select {...props}>
        <button type="button">{createElement("selectedcontent")}</button>
        {children}
      </select>
      <ChevronDown aria-hidden="true" />
    </span>
  );
}
