import { toUIWithoutWaiting } from "./toUI.ts";

// A step by step record of opening a league, for a league that sits loading
// on somebody's phone with no console to look at (a league mate's Play button
// that spun forever, 12-05). Each line goes to the page as it happens and is
// kept there (ui/util/loadLog.ts), so it is still there if this worker stops
// answering or the page is reloaded; the dashboard's Copy log hands it over.
//
// Only while a league is opening: other database opens (a clone, an export)
// say nothing.

let active = false;
let start = 0;

const now = () =>
	typeof performance !== "undefined" ? performance.now() : Date.now();

export const loadLog = (text: string) => {
	if (!active) {
		return;
	}
	const ms = Math.round(now() - start);
	toUIWithoutWaiting("loadLogLine", [`w +${ms}ms ${text}`]);
};

export const loadLogStart = (text: string) => {
	active = true;
	start = now();
	loadLog(text);
};

export const loadLogEnd = (text: string) => {
	loadLog(text);
	active = false;
};

export const errorText = (error: unknown) => {
	if (error instanceof Error) {
		const stack = (error.stack ?? "").split("\n").slice(0, 4).join(" | ");
		return `${error.name}: ${error.message}${stack ? ` [${stack}]` : ""}`;
	}
	return String(error);
};

// Counts rows in a long upgrade loop, a line every `every` rows.
export const loadLogCounter = (label: string, every = 1000) => {
	let n = 0;
	return {
		add() {
			n += 1;
			if (n % every === 0) {
				loadLog(`${label}: ${n}`);
			}
		},
		done() {
			loadLog(`${label}: ${n} done`);
		},
	};
};
