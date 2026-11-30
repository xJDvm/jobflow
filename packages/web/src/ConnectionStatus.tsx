import type { ReactElement } from "react";

import type { ConnectionStatus as Status } from "./types";

const LABELS: Readonly<Record<Status, string>> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Reconnecting…",
};

/** Props of {@link ConnectionStatus}. */
export interface ConnectionStatusProps {
  /** State of the event stream. */
  readonly status: Status;
}

/**
 * Badge with the state of the event stream. It is a polite live region, so
 * screen readers announce changes without interrupting.
 *
 * @param props The connection state.
 */
export function ConnectionStatus({ status }: ConnectionStatusProps): ReactElement {
  return (
    <p className={`status status-${status}`} role="status">
      <span className="status-dot" aria-hidden="true" />
      {LABELS[status]}
    </p>
  );
}
