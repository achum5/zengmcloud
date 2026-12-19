// WHAT THE PAGE WAS WAITING ON THE LEAGUE'S WORKER FOR, when the browser
// shut it down (promiseWorker.ts says it in the 3D log). On an iPhone the
// worker is a SharedWorker in a process of its own, and iOS can end that
// process with nothing said to the page - Alex's iPhone 16 Pro Max lost it
// 231 s into a watched game on 2026-12-19 (build 1106), with no line telling
// what it was busy with. The asks still unanswered then (and the oldest of
// them), and how long since its last answer, tell a worker that went in the
// middle of something of ours from one that went while idle.
const waiting = new Map<number, { what: string; at: number }>();
let next = 0;
let asked = 0;
let answeredAt: number | undefined;

// An ask sent (`what`: its category and name); call the returned function
// once it is answered, or fails.
export const askSent = (what: string): (() => void) => {
	const id = next;
	next += 1;
	asked += 1;
	waiting.set(id, { what, at: performance.now() });
	return () => {
		if (waiting.delete(id)) {
			answeredAt = performance.now();
		}
	};
};

// As one line for the log.
export const asksNow = (now = performance.now()): string => {
	let oldest: { what: string; at: number } | undefined;
	for (const ask of waiting.values()) {
		if (!oldest || ask.at < oldest.at) {
			oldest = ask;
		}
	}
	const secs = (ms: number) => `${(ms / 1000).toFixed(1)} s`;
	return [
		oldest
			? `${waiting.size} ${waiting.size === 1 ? "ask" : "asks"} unanswered (oldest ${oldest.what}, ${secs(now - oldest.at)})`
			: "nothing unanswered",
		answeredAt === undefined
			? "never answered"
			: `last answer ${secs(now - answeredAt)} before`,
		`${asked} asked in all`,
	].join(", ");
};

export const pendingAsksTest = {
	reset: () => {
		waiting.clear();
		next = 0;
		asked = 0;
		answeredAt = undefined;
	},
};
