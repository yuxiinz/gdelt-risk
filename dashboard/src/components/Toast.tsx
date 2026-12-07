import type { ReactElement } from "react";

export type ToastProps = {
  /** Inner HTML-safe text nodes; caller escapes / builds plain content. */
  title: string;
  body: string;
  visible: boolean;
};

/**
 * Fixed bottom-right SSE alert toast.
 * Parity with `#toast` in serving/static/index.html.
 */
export function Toast({ title, body, visible }: ToastProps): ReactElement {
  return (
    <div
      className={visible ? "toast visible" : "toast"}
      role="status"
      aria-live="polite"
    >
      <b>{title}</b>
      {body ? ` ${body}` : null}
    </div>
  );
}
