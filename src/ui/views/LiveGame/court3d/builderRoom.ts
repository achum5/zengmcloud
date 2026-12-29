import { workersUpAs } from "./held.ts";
import { coarseHere } from "./here.ts";
import { onMemoryShort } from "./memory.ts";
import { makeRoom } from "./noRoom.ts";
import { makePageNote } from "./pageNote.ts";
import { pageLost, qualityHere } from "./quality.ts";
import { logLine } from "./runLog.ts";

// Room for a builder beside a picture, on this phone: see buildFirst.ts.
export const besideRoom = makeRoom("court3dNoRoomBeside");

// ROOM FOR ONE BUILDER, AND NO MORE. Before its picture is up, a phone builds
// a game with two builders at once, sharing its parts out (stager.ts's HALVES)
// - and a game built whole by them is the fullest the tab ever is: 740 MB of
// WebKit's own memory, where a picture with one builder beside it is 620 to 650
// (GitHub's machine, 2026-12-29). So a phone with no room for a builder beside
// its picture has none for two of them either: it was sent there to build its
// games whole, and went at it (Ben's iPhone 15, log F6CDXR8J: 43 parts of 47
// in, short of memory from the third second on, nothing of the 3D up). And one
// short of memory with the two of them up, or gone so, has none whatever it has
// beside its picture: of some seventy games built first in the logs sent in, no
// other phone's was ever short.
//
// So one of them on such a phone, for a day: the same parts, a good many laid
// out and then played out by a fresh one (stager.ts's TURN_PER) - less than
// half of what the two take, and the same game, in later.
const twoRoom = makeRoom("court3dNoRoomTwo");

// (GONE SO: noted while a game is built before its picture is up, with the most
// builders there were at once.)
type Note = { what: string; builders: number };
let building: Note[] = [];
const note = makePageNote("court3dBuilding", () => {
	const now = building.at(-1)!;
	now.builders = Math.max(now.builders, workersUpAs("builder"));
	return now;
});
let looked = false;
const lookForGone = () => {
	if (looked || !coarseHere()) {
		return;
	}
	looked = true;
	const left = note.left();
	if (left === undefined) {
		return;
	}
	const { what, builders } = JSON.parse(left) as Note;
	pageLost();
	const two = builders > 1;
	if (two) {
		twoRoom.none();
	}
	logLine(
		`the page before went as a game was built, no picture up (${what}), ${two ? "two builders at it: one at a time for a day" : "one builder at a time at it"}`,
	);
};
// (`what`: the game being built.)
export const watchFirstBuilt = (what: string): (() => void) => {
	if (!coarseHere() || typeof document === "undefined") {
		return () => {};
	}
	lookForGone();
	const mine: Note = { what, builders: 0 };
	building.push(mine);
	const stop = note.keep();
	return () => {
		building = building.filter((one) => one !== mine);
		stop();
	};
};

// Whether two builders may be up at once on this phone, no picture up. (Never
// where its owner has the 3D at its barest: see quality.ts.)
export const twoBuildHere = (): boolean => {
	lookForGone();
	return qualityHere().detail !== "bare" && besideRoom.now() && twoRoom.now();
};
export const noRoomForTwo = (why: string) => {
	if (coarseHere() && twoRoom.now()) {
		twoRoom.none();
		logLine(
			`${why}: no room for two on this phone, one builder at a time for a day`,
		);
	}
};
onMemoryShort(() => {
	if (workersUpAs("builder") > 1) {
		noRoomForTwo("short of memory with two builders up");
	}
});
