// How often the health tick runs (connect.ts).
export const HEALTH_TICK_MS = 5000;

// When this device last came back from being parked. Ticked by something
// that runs only while awake (the health tick): a gap far longer than its
// period is time spent asleep. The UI saying the app is in front again
// counts too, and a gap noticed between ticks counts at once - a listener
// delivery can beat the first tick back.
export const createWakeClock = (
	tickMs: number,
	now: () => number = Date.now,
) => {
	const SLEPT_MS = 3 * tickMs;
	let lastTick: number | undefined;
	let wokeAt = 0;
	const check = () => {
		const t = now();
		if (lastTick !== undefined && t - lastTick > SLEPT_MS) {
			wokeAt = t;
		}
		return t;
	};
	return {
		tick: () => {
			lastTick = check();
		},
		woke: () => {
			wokeAt = now();
		},
		wokeAt: () => {
			check();
			return wokeAt;
		},
	};
};
