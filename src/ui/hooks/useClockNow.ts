import { useEffect, useState } from "react";
import { clockTickMs, type LeagueClock } from "../../common/leagueClock.ts";

// The time, kept going as often as the league's clock on screen needs.
export const useClockNow = (clock: LeagueClock) => {
	const [now, setNow] = useState(() => Date.now());
	const tickMs = clockTickMs(clock, now);
	useEffect(() => {
		const id = setInterval(() => setNow(Date.now()), tickMs);
		return () => clearInterval(id);
	}, [tickMs]);
	return now;
};
