import { useEffect, useRef, useState } from "react";

const LATE_MS = 5000;

// Something of a GM's in a league with a server of its own, shown as it was just
// changed: the server has it a moment later, and may refuse.
export const useSentLater = <T>(
	value: T,
	send: (next: T) => Promise<unknown>,
) => {
	const key = JSON.stringify(value);
	const [shown, setShown] = useState<T>(value);
	const known = useRef(key);
	const sent = useRef<string | undefined>(undefined);
	useEffect(() => {
		known.current = key;
		if (sent.current === undefined || sent.current === key) {
			sent.current = undefined;
			setShown(JSON.parse(key));
		}
	}, [key]);

	const change = async (next: T) => {
		const mine = JSON.stringify(next);
		sent.current = mine;
		setShown(next);
		try {
			await send(next);
			await new Promise((resolve) => {
				setTimeout(resolve, LATE_MS);
			});
		} finally {
			// (Refused, or something in it is gone since.)
			if (sent.current === mine) {
				sent.current = undefined;
				setShown(JSON.parse(known.current));
			}
		}
	};

	return [shown, change] as const;
};
