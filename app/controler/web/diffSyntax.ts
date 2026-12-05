import { useMemo } from "react";
import { highlightCode } from "@lezer/highlight";
import {
  parseDiff,
  tokenize,
  markEdits,
  type FileData,
  type ChangeData,
  type TokenPath,
  type TokenizeEnhancer,
} from "react-diff-view";
import { parserForFile, syntaxColors } from "./fileSyntax";
import { CODE_CHARS } from "./windowing";

// The tokenizer allocates space up to the absolute line number, even for a one-line patch.
const MAX_TOKEN_LINE = 65536;

// Preserve full lines for quotes while keeping the existing display and tokenization budget.
const oversizedLines = new WeakMap<ChangeData, string>();

export function sourceLine(change: ChangeData) {
  return oversizedLines.get(change) ?? change.content;
}

export function useParsedDiff(text: string, path?: string) {
  return useMemo(() => {
    try {
      // GitHub's diffHunk omits the file headers required by the patch parser.
      const parsed = parseDiff(
        text.startsWith("@@ ") ? `--- a/code\n+++ b/code\n${text}` : text,
      );
      // parseDiff drops paths from plain unified headers without timestamps.
      const headers =
        /^--- ([^\t\r\n]+)(?:\t[^\r\n]*)?\r?\n\+\+\+ ([^\t\r\n]+)/.exec(text);
      for (const file of parsed) {
        file.oldPath ||= headers?.[1] ?? path ?? "";
        file.newPath ||= headers?.[2] ?? path ?? "";
        for (const hunk of file.hunks) {
          for (const change of hunk.changes) {
            if (change.content.length > CODE_CHARS) {
              oversizedLines.set(change, change.content);
              change.content = "字符太多";
            }
          }
        }
      }
      return parsed;
    } catch {
      // A fenced diff can be an incomplete patch or just an illustrative snippet.
      return [];
    }
  }, [text, path]);
}

/** Parse each side of a hunk separately: missing lines between hunks are not source context. */
function highlightHunks(file: FileData): TokenizeEnhancer {
  return (pair) => {
    for (const side of ["old", "new"] as const) {
      const old = side === "old";
      const parser = parserForFile(old ? file.oldPath : file.newPath);
      if (!parser) continue;
      const lines = pair[old ? 0 : 1];
      for (const hunk of file.hunks) {
        const text = hunk.changes
          .filter((change) => change.type !== (old ? "insert" : "delete"))
          .map((change) => change.content)
          .join("\n");
        if (!text) continue;
        let index = (old ? hunk.oldStart : hunk.newStart) - 1;
        let line: TokenPath[] = [];
        highlightCode(
          text,
          parser.parse(text),
          syntaxColors,
          (value, className) => {
            const leaf = { type: "text", value };
            line.push(
              className ? [{ type: "element", className }, leaf] : [leaf],
            );
          },
          () => {
            lines[index++] = line;
            line = [];
          },
        );
        lines[index] = line;
      }
    }
    return pair;
  };
}

export function useDiffTokens(file: FileData) {
  return useMemo(
    () =>
      file.hunks.some(
        (hunk) =>
          Math.max(hunk.oldStart, hunk.newStart) + hunk.changes.length - 1 >
          MAX_TOKEN_LINE,
      )
        ? undefined
        : tokenize(file.hunks, {
            enhancers: [highlightHunks(file), markEdits(file.hunks)],
          }),
    [file],
  );
}
