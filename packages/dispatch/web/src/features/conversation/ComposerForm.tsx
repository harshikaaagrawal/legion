import type { ComponentProps, ReactNode, RefObject, SubmitEvent } from "react";

import { ARM_ON_PRESS } from "../../components/focus-place";
import type { usePressCapture } from "../../lib/usePressCapture";
import { ComposerLateStatus } from "./ComposerLateStatus";

export function ComposerForm({
  ariaLabel,
  children,
  className,
  formRef,
  frame,
  frameRef,
  heldSend,
  late,
  outlined,
  pressCapture,
  submit,
}: {
  readonly ariaLabel: string;
  readonly children: ReactNode;
  readonly className: string;
  readonly formRef: RefObject<HTMLFormElement | null>;
  readonly frame: string | undefined;
  readonly frameRef: RefObject<HTMLDivElement | null>;
  /** Arms the form's focus hand-off on a press (`MentionComposerProps.heldSend`). */
  readonly heldSend: boolean;
  readonly late: ComponentProps<typeof ComposerLateStatus> | undefined;
  readonly outlined: boolean;
  /** Keeps the press that submits the form, for the timed comment's mark (`usePressCapture`). */
  readonly pressCapture: Pick<
    ReturnType<typeof usePressCapture>,
    "onClickCapture" | "onKeyDownCapture"
  >;
  readonly submit: (event: SubmitEvent<HTMLFormElement>) => void;
}): ReactNode {
  const form = (
    <form
      aria-label={ariaLabel}
      className={className}
      data-issue-composer={outlined ? "" : undefined}
      {...(heldSend ? ARM_ON_PRESS : undefined)}
      onClickCapture={(event) => {
        if (heldSend) ARM_ON_PRESS.onClickCapture(event);
        pressCapture.onClickCapture(event);
      }}
      onKeyDownCapture={(event) => {
        if (heldSend) ARM_ON_PRESS.onKeyDownCapture(event);
        pressCapture.onKeyDownCapture(event);
      }}
      onSubmit={submit}
      ref={formRef}
    >
      {children}
      {late === undefined ? null : <ComposerLateStatus {...late} />}
    </form>
  );
  return frame === undefined ? (
    form
  ) : (
    <div className={frame} ref={frameRef}>
      {form}
    </div>
  );
}
