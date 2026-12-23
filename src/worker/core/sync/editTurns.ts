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

// The edits under way that a landing waits for, and since when the ones still
// writing have been.
const edits = new Set<EditTurn>();
const writing = new Map<EditTurn, number>();
let landing: Promise<void> | undefined;
const waitingForEdits = new Set<() => void>();
let landings: Promise<unknown> = Promise.resolve();

// An edit starts, once no version is being written.
export const beginEdit = async (): Promise<EditTurn> => {
	while (landing) {
		await landing;
	}
	const turn: EditTurn = {
		done: () => {
			writing.delete(turn);
			const since = Date.now() - WAIT_FOR_EDITS_MS;
			return ![...writing.values()].some((startedAt) => startedAt > since);
		},
		end: () => {
			writing.delete(turn);
			if (edits.delete(turn) && edits.size === 0) {
				for (const go of waitingForEdits) {
					go();
				}
			}
		},
	};
	edits.add(turn);
	writing.set(turn, Date.now());
	return turn;
};

// Write a version (or a run of them), between edits and one at a time.
export const landBetweenEdits = <T>(land: () => Promise<T>): Promise<T> => {
	const turn = landings.then(async () => {
		if (edits.size > 0) {
			await new Promise<void>((resolve) => {
				const go = () => {
					clearTimeout(timer);
					waitingForEdits.delete(go);
					resolve();
				};
				const timer = setTimeout(() => {
					edits.clear();
					writing.clear();
					go();
				}, WAIT_FOR_EDITS_MS);
				waitingForEdits.add(go);
			});
		}
		let done!: () => void;
		landing = new Promise((resolve) => {
			done = resolve;
		});
		try {
			return await land();
		} finally {
			landing = undefined;
			done();
		}
	});
	landings = turn.catch(() => {});
	return turn;
};
