import type { CSSProperties } from "react";
import { RECAP_AI } from "../util/recapAIProvider.ts";

// The "Claude" button in the recap Copy → Claude → Paste flow. Opens Claude's
// native app if installed (else its web page), in a new tab so the BBGM tab is
// never navigated away.
export const RecapAIButton = ({ style }: { style?: CSSProperties }) => {
	return (
		<a
			className="btn btn-sm btn-light-bordered"
			style={style}
			href={RECAP_AI.url}
			target="_blank"
			rel="noopener noreferrer"
			title={RECAP_AI.title}
		>
			{RECAP_AI.label}
		</a>
	);
};

export default RecapAIButton;
