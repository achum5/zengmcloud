import { meterHere } from "./gpu/setting.ts";
import { coarseHere } from "./here.ts";
import { makeTrial } from "./trial.ts";

// A TRIAL, ON A PHONE THAT ASKS FOR IT (the owner, 2026-12-22): a game's 3D
// up once the first of it is built, the rest built beside its picture - in
// place of all of it built first, what every phone does (see buildFirst.ts).
// Held back everywhere else: on the machine that deploys it, the phone's
// memory test (tools/court3d-memory/budget.ts gate) had the tab at 1,611 to
// 2,058 MB at most over nine runs of it - its line 1,780 - and 1,437 to 1,570
// with the game built whole first. (Safari made to clear up as they go took
// 300 MB off here and nothing there: a builder holds some 220 MB of its own
// cleared up in full.) What a real iPhone makes of the two at once is what
// the trial is for: its log says (see runLog.ts), so it is offered by the log
// in Global Settings - and in a game's gear with the frame rate shown, or once
// it is on.
export const fastStart = makeTrial("court3dFastStart", "court3dNoRoomBeside");

export const fastStartHere = fastStart.here;
export const setFastStart = fastStart.set;
export const useFastStart = fastStart.use;

export const fastStartOffered = (): boolean =>
	coarseHere() && (meterHere() || fastStartHere());
