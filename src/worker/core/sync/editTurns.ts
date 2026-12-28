// EDITS AND LANDINGS TAKE TURNS.
//
// An action reads the league, works something out and writes it, over many
// awaits, and then what it wrote is queued for the room. A league mate's
// version landing in the middle of that changed the league under it: a player
// it had already read as a free agent was on a team by the time it signed him,
// and an edit that was captured but not queued yet was in neither of the
// places a landing looks for this device's own changes, so theirs went over
// it here while the room had it on top.
//
// So a version is written between edits: once the ones under way have their
// changes queued, and before the next one starts. What the landing then lays
// itself under (v2/applyVersion.ts) is all there is.
//
// Not a sim or a phase change: those run for minutes, and a version landing
// under one is dealt with where it goes up (stale advances, v2/engine.ts).

// An edit is over in well under a second. One that isn't - or one that is
// itself waiting for a version to land - doesn't hold the league up longer
// than this, once: then what lands is laid as well as it can be under what is
// being written (changeTracker.land).
//
// That is for one still writing. What has been taken from the tracker and isn't
// queued yet is in neither of the two places, so a version never lands then,
// however long it takes: a day simmed on a bad connection was given up on after
// these 5 seconds, a signing landed under it unseen, and the free agent was on
// one team on the computer that simmed and on another everywhere else (12-28).
// Nothing in between waits for the connection, or for a version to land.
//
// And one at a time: an edit made on top of a day is in line behind it.
const WAIT_FOR_EDITS_MS = 5000;

export type EditTurn = {
	// It has stopped writing. True: what was written is for it to send. False:
	// another is still under way, and sends all of it with its own. (A trade
	// refreshes the screen halfway through, and a call the screen made then used
	// to send the half that was written - as a change of its own, that could go
	// up without the other half.)
	done: () => boolean;
	// Its changes are queued, or it had none.
	end: () => void;
};

export type QueueTurn = {
	// What it was taking to the queue can't stand (changeTracker's `lost`), and
	// is written back as it was, ahead of any version that waits to land.
	takeBack: <T>(write: () => Promise<T>) => Promise<T>;
	end: () => void;
};

// The edits under way that a landing waits for, and since when the ones still
// writing have been.
const edits = new Set<EditTurn>();
const writing = new Map<EditTurn, number>();
// What is on its way from the tracker to the queue.
let queueing: QueueTurn | undefined;
let landing = false;
let landings: Promise<unknown> = Promise.resolve();

// Whoever waits looks again whenever any of that changes.
const waiting = new Set<() => void>();
const somethingEnds = () =>
	new Promise<void>((resolve) => {
		waiting.add(resolve);
	});
const lookAgain = () => {
	const all = [...waiting];
	waiting.clear();
	for (const go of all) {
		go();
	}
};

// Write once nothing is `busy`, which is asked patiently for the first seconds
// only. (Nothing can start between the last look and the writing.)
const writeOnceFree = async <T>(
	busy: (patient: boolean) => boolean,
	write: () => Promise<T>,
): Promise<T> => {
	let patient = true;
	const timer = setTimeout(() => {
		patient = false;
		lookAgain();
	}, WAIT_FOR_EDITS_MS);
	while (landing || busy(patient)) {
		await somethingEnds();
	}
	clearTimeout(timer);
	landing = true;
	try {
		return await write();
	} finally {
		landing = false;
		lookAgain();
	}
};

// An edit starts, once no version is being written.
export const beginEdit = async (): Promise<EditTurn> => {
	while (landing) {
		await somethingEnds();
	}
	const turn: EditTurn = {
		done: () => {
			writing.delete(turn);
			const since = Date.now() - WAIT_FOR_EDITS_MS;
			return ![...writing.values()].some((startedAt) => startedAt > since);
		},
		end: () => {
			writing.delete(turn);
			edits.delete(turn);
			lookAgain();
		},
	};
	edits.add(turn);
	writing.set(turn, Date.now());
	return turn;
};

// What was written is taken from the tracker to the queue, once no version is
// being written, and none is till it's there.
export const beginQueueing = async (): Promise<QueueTurn> => {
	while (landing || queueing) {
		await somethingEnds();
	}
	const turn: QueueTurn = {
		// (Not in line with the versions: those wait for this.)
		takeBack: (write) =>
			writeOnceFree((patient) => patient && writing.size > 0, write),
		end: () => {
			if (queueing === turn) {
				queueing = undefined;
				lookAgain();
			}
		},
	};
	queueing = turn;
	return turn;
};

// Write now if nothing is under way, or not at all: a repair of this device's
// own copy, which can wait and nothing waits for.
export const writeIfFree = async (
	write: () => Promise<void>,
): Promise<boolean> => {
	if (landing || queueing !== undefined || edits.size > 0) {
		return false;
	}
	landing = true;
	try {
		await write();
	} finally {
		landing = false;
		lookAgain();
	}
	return true;
};

// Write a version (or a run of them), between edits and one at a time.
export const landBetweenEdits = <T>(land: () => Promise<T>): Promise<T> => {
	const turn = landings.then(() =>
		writeOnceFree((patient) => {
			if (!patient) {
				edits.clear();
				writing.clear();
			}
			return edits.size > 0 || queueing !== undefined;
		}, land),
	);
	landings = turn.catch(() => {});
	return turn;
};
