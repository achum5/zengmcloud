import { heldText } from "./held.ts";
import { logLine } from "./runLog.ts";

// WHAT THE 3D HOLDS (see held.ts) INTO THE LOG while a 3D game is up: every LOG_EVERY_MS, and each time it
// is counted at a new high (by HIGH_BY more than the last told, at most
// once every HIGH_EVERY_MS) - looked at every LOOK_MS.
const MB = 2 ** 20;
const LOOK_MS = 1000;
const LOG_EVERY_MS = 10_000;
const HIGH_BY = 32 * MB;
const HIGH_EVERY_MS = 2000;
let watchers = 0;
let timer: ReturnType<typeof setInterval> | undefined;
let loggedAt = -Infinity;
let high = 0;
let highAt = -Infinity;
const look = () => {
	const now = performance.now();
	const { text, total } = heldText();
	if (total > high + HIGH_BY && now - highAt >= HIGH_EVERY_MS) {
		high = total;
		highAt = now;
		loggedAt = now;
		logLine(`memory held at a new high: ${text}`);
		return;
	}
	if (now - loggedAt >= LOG_EVERY_MS) {
		loggedAt = now;
		high = Math.max(high, total);
		logLine(`memory held: ${text}`);
	}
};
// Watched while what asks wants it (a game's scene up: see Court3D) - what
// this gives back stops it.
export const watchHeld = (): (() => void) => {
	watchers += 1;
	if (!timer) {
		high = 0;
		loggedAt = performance.now() - LOG_EVERY_MS + LOOK_MS;
		timer = setInterval(look, LOOK_MS);
	}
	let done = false;
	return () => {
		if (done) {
			return;
		}
		done = true;
		watchers -= 1;
		if (watchers === 0) {
			clearInterval(timer);
			timer = undefined;
		}
	};
};
