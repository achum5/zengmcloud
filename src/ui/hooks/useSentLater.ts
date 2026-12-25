import { useEffect, useState } from "react";

const LATE_MS = 5000;

// Something of a GM's that the room keeps, shown as it was just changed: the room
// has it a moment later, and a league's own server may refuse.
export const useSentLater = <T>(
	value: T,
	send: (next: T) => Promise<unknown>,
) => {
	const key = JSON.stringify(value);
	const [sent, setSent] = useState<{ key: string; value: T } | undefined>();
	useEffect(() => {
		// (The room has it now.)
		setSent((now) => (now?.key === key ? undefined : now));
	}, [key]);

	const change = async (next: T) => {
		const mine = { key: JSON.stringify(next), value: next };
		setSent(mine);
		try {
			await send(next);
			await new Promise((resolve) => {
				setTimeout(resolve, LATE_MS);
			});
		} finally {
			// (Refused, or something in it is gone since.)
			setSent((now) => (now === mine ? undefined : now));
		}
	};

	// What the room has is shown at once: a change made to anything older would
	// take its place.
	return [sent ? sent.value : value, change] as const;
};
