import { useEffect, useState } from "react";
import { clockTickMs, type LeagueClock } from "../../common/leagueClock.ts";
import { roomNow } from "../../common/roomClock.ts";

// The time, kept going as often as the league's clock on screen needs.
export const useClockNow = (clock: LeagueClock) => {
	const [now, setNow] = useState(() => roomNow());
	const tickMs = clockTickMs(clock, now);
	useEffect(() => {
		const id = setInterval(() => setNow(roomNow()), tickMs);
		return () => clearInterval(id);
	}, [tickMs]);
	return now;
};
