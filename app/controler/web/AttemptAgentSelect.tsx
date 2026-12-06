import { useEffect, useState } from "react";
import { Code } from "lucide-react";
import { workerAgentSettings } from "./api";
import { Select } from "./components/ui/select";
import { agentLabels, codingAgents, type CodingAgent } from "./types";

/** The empty option defers binding until dispatch; it is not a guessed agent. */
export function AttemptAgentSelect({
  value,
  onChange,
  disabled,
}: {
  value: CodingAgent | undefined;
  onChange: (agent: CodingAgent | undefined) => void;
  disabled: boolean;
}) {
  const [workerDefault, setWorkerDefault] = useState<CodingAgent>();
  useEffect(() => {
    const request = new AbortController();
    void workerAgentSettings(request.signal)
      .then((workers) => {
        // Dispatch chooses the worker later. Only name a default if the workers agree.
        const candidate =
          workers[0]?.default_coding_agent ?? workers[0]?.coding_agent;
        if (
          !request.signal.aborted &&
          candidate &&
          workers.every(
            (w) =>
              (w.default_coding_agent ?? w.coding_agent) === candidate &&
              w.allowed_coding_agents.includes(candidate),
          )
        )
          setWorkerDefault(candidate);
      })
      .catch(() => {}); // A missing preview must not prevent manual selection.
    return () => request.abort();
  }, []);
  return (
    <span className="composer-agent">
      <Select
        leadingIcon={Code}
        aria-label="新一轮编码 Agent"
        title="选择新一轮编码后端"
        value={value === workerDefault ? "" : (value ?? "")}
        disabled={disabled}
        onChange={(event) =>
          onChange(codingAgents.find((agent) => agent === event.target.value))
        }
      >
        <option key={`default-${workerDefault ?? "worker"}`} value="">
          {workerDefault ? agentLabels[workerDefault] : "Worker 默认"}
        </option>
        {codingAgents
          .filter((agent) => agent !== workerDefault)
          .map((agent) => (
            <option key={agent} value={agent}>
              {agentLabels[agent]}
            </option>
          ))}
      </Select>
    </span>
  );
}
