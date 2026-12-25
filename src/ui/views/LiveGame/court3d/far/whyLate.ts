import { renderTaken } from "../renderTime.ts";

// WHY A TURN OF THE SCREEN'S CAME LATE TO THE PAGE, as near as the page can
// tell: its thread busy with something else just before - drawn again (React's),
// its memory cleared, or what else -, a picture sent the card with the frame
// told last, or none of these: the browser's own, or the phone's. (How often a
// picture is sent before one on time told with it: that much of it is chance.)
// Looked in on every few ms, only where the frame rate is looked at (see
// gpu/setting.ts).
const LOOK_MS = 4;
const LOOK_LATE_MS = 2;
const BUSY_MS = 4;
type Why = "drawn again" | "memory cleared" | "busy" | "pictures" | "none";
const WHYS: Record<Why, string> = {
	"drawn again": "the page drawn again",
	"memory cleared": "its memory cleared",
	busy: "the page busy",
	pictures: "pictures sent the card",
	none: "none of these",
};

export type WhyLate = {
	// A turn come: late or not, by how much (ms), and whether pictures went to
	// the card since the last.
	turn: (late: boolean, by: number, pictures: boolean) => void;
	// (So much of the time since, the page's own doing for the picture.)
	own: (ms: number) => void;
	// How many were late, how many on time, and why, since the last asked.
	told: () => { late: number; onTime: number; why: string };
	stop: () => void;
};

export const makeWhyLate = (): WhyLate => {
	let lookAt = -Infinity;
	let busy = 0;
	let busyTo = -Infinity;
	let next: ReturnType<typeof setTimeout> | undefined;
	let clearRef: WeakRef<object> | undefined;
	const look = () => {
		const now = performance.now();
		const late = now - lookAt - LOOK_MS;
		if (late > LOOK_LATE_MS) {
			busy += late;
			busyTo = now;
		}
		lookAt = now;
	};
	const lookIn = () => {
		look();
		next = setTimeout(lookIn, LOOK_MS);
	};
	const whys = new Map<Why, number>();
	const lates: number[] = [];
	let onTime = 0;
	let onTimeSent = 0;
	return {
		turn: (late, by, pictures) => {
			clearTimeout(next);
			look();
			const drawn = renderTaken();
			const cleared = clearRef !== undefined && clearRef.deref() === undefined;
			if (late) {
				const why: Why =
					busy >= BUSY_MS && lookAt - busyTo < LOOK_MS
						? drawn >= busy / 2
							? "drawn again"
							: cleared
								? "memory cleared"
								: "busy"
						: pictures
							? "pictures"
							: "none";
				whys.set(why, (whys.get(why) ?? 0) + 1);
				lates.push(by);
			} else {
				onTime += 1;
				onTimeSent += pictures ? 1 : 0;
			}
			clearRef = typeof WeakRef === "function" ? new WeakRef({}) : undefined;
			busy = 0;
			next = setTimeout(lookIn, LOOK_MS);
		},
		own: (ms) => {
			lookAt += ms;
		},
		told: () => {
			const by = lates.sort((a, b) => a - b);
			const sent = Math.round((100 * onTimeSent) / Math.max(1, onTime));
			const all = {
				late: by.length,
				onTime,
				why:
					by.length === 0
						? ""
						: ` (${[...whys]
								.sort((a, b) => b[1] - a[1])
								.map(([why, n]) => `${WHYS[why]} ${n}`)
								.join(
									", ",
								)}; ${Math.round(by[by.length >> 1]!)} ms, at the most ${Math.round(by.at(-1)!)}${sent > 0 ? `; pictures sent before ${sent}% of those on time` : ""})`,
			};
			whys.clear();
			lates.length = 0;
			onTime = 0;
			onTimeSent = 0;
			return all;
		},
		stop: () => {
			clearTimeout(next);
		},
	};
};
