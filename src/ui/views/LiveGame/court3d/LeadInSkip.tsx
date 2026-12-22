// THE WAY PAST A LEAD-IN, in the one place all the way through it (the corner
// at the foot of the picture, on the right), from the city to the starters:
// how far the game is built while there is nothing to go to yet, then the way
// there.

export const LeadInSkip = ({
	onSkip,
	done,
	label = "Skip",
}: {
	// (None: nothing to go to yet.)
	onSkip?: () => void;
	// How far the game is built, 0 to 1, while it is.
	done?: number;
	label?: string;
}) => {
	if (!onSkip && done === undefined) {
		return null;
	}
	const far = Math.round((done ?? 1) * 100);
	const look = {
		position: "absolute",
		right: "2cqw",
		bottom: "2cqw",
		zIndex: 2,
		padding: "0.4em 0.9em",
		fontFamily: "system-ui, -apple-system, Segoe UI, Roboto, sans-serif",
		fontWeight: 700,
		fontSize: "clamp(11px, 1.6cqw, 14px)",
		lineHeight: 1.5,
		fontVariantNumeric: "tabular-nums",
		color: "#fff",
		border: "1px solid rgba(255, 255, 255, 0.35)",
		borderRadius: 999,
	} as const;
	return onSkip ? (
		<button
			type="button"
			onClick={onSkip}
			style={{
				...look,
				background: "rgba(10, 10, 14, 0.7)",
				cursor: "pointer",
				pointerEvents: "auto",
			}}
		>
			{label} ›
		</button>
	) : (
		<div
			style={{
				...look,
				background: `linear-gradient(90deg, rgba(110, 116, 128, 0.7) ${far}%, rgba(10, 10, 14, 0.7) ${far}%)`,
			}}
		>
			Loading {far}%
		</div>
	);
};
