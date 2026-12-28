import {
	clipLean,
	clipsUp,
	detailAt,
	detailBare,
	detailBareNow,
	detailFromBottom,
	onDetailChange,
	tellDetail,
} from "../detail.ts";
import {
	buildingNow,
	countedHere,
	type Elsewhere,
	onWorkersUp,
	tellElsewhere,
	type WorkerHeld,
	workerReport,
	workersUpAs,
} from "../held.ts";
import { memoryShortHere, onMemoryShort, tellMemoryShort } from "../memory.ts";

// ONE TAB, TWO THREADS. What a phone's game is drawn with goes by what its
// whole tab is doing: a game being built beside it, how much is held against
// its budget, the browser short of memory, a clip up (see detail.ts, held.ts,
// memory.ts). With the court on a thread of its own each side knows half of
// it - the court made all its heads with depth beside a builder it knew
// nothing of, 20 to 40 MB and a third of the processor with the two of them
// (2026-12-24). So each side tells the other its half: as it changes, and
// how much it holds every so often.
const EVERY_MS = 2000;

export type PageBeside = Elsewhere & {
	short: boolean;
	clip: boolean;
	bare: boolean;
};
export type CourtBeside = {
	held: WorkerHeld;
	short: boolean;
	step: { at: number; of: number };
};

// Told `say` now, whenever it changes, and every so often.
const saying = (say: () => void, on: ((f: () => void) => () => void)[]) => {
	say();
	const offs = on.map((f) => f(say));
	const timer = setInterval(say, EVERY_MS);
	return () => {
		clearInterval(timer);
		for (const off of offs) {
			off();
		}
	};
};

// THE PAGE'S SIDE: `say` each time there is something to; `hear` what the
// court says. (A game is on, for all the page makes for another meanwhile:
// see detail.ts headsAheadHeldNow.)
export const pageBeside = (
	say: (m: PageBeside) => void,
	held: (h: WorkerHeld) => void,
) => {
	const gameGone = detailFromBottom();
	const stop = saying(() => {
		say({
			builders: workersUpAs("builder"),
			waits: buildingNow(),
			bytes: countedHere(),
			short: memoryShortHere(),
			clip: clipsUp(),
			bare: detailBareNow(),
		});
	}, [onWorkersUp, onMemoryShort]);
	return {
		hear: (m: CourtBeside) => {
			held(m.held);
			tellMemoryShort(m.short);
			tellDetail(m.step);
		},
		stop: () => {
			stop();
			gameGone();
			tellMemoryShort(false);
			tellDetail(undefined);
		},
	};
};

// THE COURT'S.
export const courtBeside = (say: (m: CourtBeside) => void) => {
	let clipGone: (() => void) | undefined;
	const stop = saying(() => {
		say({
			held: workerReport(),
			short: memoryShortHere(),
			step: detailAt(),
		});
	}, [onDetailChange, onMemoryShort]);
	return {
		hear: (m: PageBeside) => {
			tellElsewhere(m);
			tellMemoryShort(m.short);
			detailBare(m.bare);
			if (m.clip) {
				clipGone ??= clipLean();
			} else {
				clipGone?.();
				clipGone = undefined;
			}
		},
		stop: () => {
			stop();
			clipGone?.();
			tellElsewhere(undefined);
			tellMemoryShort(false);
		},
	};
};
