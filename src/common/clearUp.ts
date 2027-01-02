// A CLEAR-UP THROUGH ALL OF A THREAD'S MEMORY, MADE TO HAPPEN. Nothing asks
// JavaScriptCore for one, but it does one once enough has been made that was
// still held at the clear-up before. So: empty buffers (never written to, so no
// memory of their own), held till one clear-up has gone by and let go of then;
// the next goes through everything. Which kind it was is told by two little
// things: one let go of at once (gone at any clear-up), and one held over a
// clear-up (gone only at one through all of it).
//
// (Only where nobody else does it: Chrome's and Firefox's clear up by themselves
// while idle.)
const MB = 1 << 20;
// (That much asked for at once, then a breath: its thread goes on meanwhile,
// and the clear-up, on a thread beside it, keeps up.)
const AT_ONCE = 8;
const BREATH_MS = 20;
// (No clear-up told by then: given up.)
const MOST_MB = 1024;

// Told whether it came to that.
export type Clearing = { stop: () => void; done: Promise<boolean> };

export const needsClearing = () =>
	typeof navigator !== "undefined" &&
	navigator.userAgent.includes("AppleWebKit") &&
	!navigator.userAgent.includes("Chrome/");

// (Kept: one let go of itself tells nothing.)
const gone =
	typeof FinalizationRegistry === "undefined"
		? undefined
		: new FinalizationRegistry<() => void>((tell) => {
				tell();
			});

export const clearsThrough = (): Clearing => {
	let stopped = false;
	const run = async () => {
		if (!gone || !needsClearing()) {
			return false;
		}
		let any = false;
		let all = false;
		gone.register({}, () => {
			any = true;
		});
		let held: object[] = [{}];
		gone.register(held[0]!, () => {
			all = true;
		});
		for (let mb = 0; mb < MOST_MB && !all && !stopped; mb += AT_ONCE) {
			for (let i = 0; i < AT_ONCE; i++) {
				const buffer = new ArrayBuffer(MB);
				if (!any) {
					held.push(buffer);
				}
			}
			await new Promise((resolve) => {
				setTimeout(resolve, BREATH_MS);
			});
			if (any) {
				held = [];
			}
		}
		return all;
	};
	return {
		stop: () => {
			stopped = true;
		},
		done: run(),
	};
};
