import { useState, type CSSProperties } from "react";
import { newLogCode, sendLog } from "../util/sendLog.ts";

// A log sent in one tap (see sendLog.ts): its code copied, to paste - and on
// the button after, wherever the browser won't copy.
export const SendLogButton = ({
	name,
	text,
	className,
	style,
}: {
	// What it is the log of, pasted ahead of its code.
	name: string;
	text: () => string;
	className?: string;
	style?: CSSProperties;
}) => {
	const [state, setState] = useState<
		"sending" | "failed" | { code: string; copied: boolean } | undefined
	>();
	return (
		<button
			type="button"
			className={className}
			style={style}
			disabled={state === "sending"}
			title="Send the log and copy its code"
			onClick={async (event) => {
				event.stopPropagation();
				setState("sending");
				const code = newLogCode();
				// (Copied right in the tap: a phone's browser won't later.)
				const copying = Promise.resolve()
					.then(() => navigator.clipboard.writeText(`${name} ${code}`))
					.then(
						() => true,
						() => false,
					);
				try {
					await sendLog(code, text());
					setState({ code, copied: await copying });
				} catch (error) {
					console.error(error);
					setState("failed");
				}
			}}
		>
			{state === undefined
				? "Send log"
				: state === "sending"
					? "Sending…"
					: state === "failed"
						? "Couldn't send, try again"
						: `${state.copied ? "Copied" : "Sent"}: ${state.code}`}
		</button>
	);
};
