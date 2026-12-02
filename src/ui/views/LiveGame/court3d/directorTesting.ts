// Shared by the 3D director's tests (director*.test.ts), split across
// files so they run side by side.
import { type CourtTimeline } from "./director.ts";
import { BASE_IDS, RELEASE_IDS } from "./jumpers.ts";
import { bodyOf } from "./poses.ts";

export const body = bodyOf();
export const bodyFor = () => body;
// What a man is doing as he lets a shot go.
export const SHOOTING = new Set<string>([
	"shoot",
	"fade",
	"hook",
	"layup",
	"fingerRoll",
	"layupClutch",
	"layupHop",
	"powerLayup",
	"scoop",
	"dunk",
	"dunk1",
	"dunkPump",
	"dunkPump1",
	"tomahawk",
	"windmill",
	"block",
	// (His own jumper out of the library - see jumpers.ts - leaning away
	// from a hand up at it or not.)
	...BASE_IDS.flatMap((b) =>
		RELEASE_IDS.flatMap((r) => [
			`jumper_${b}_${r}`,
			`jumper_${b}_${r}_L`,
			`jumper_${b}_${r}_R`,
		]),
	),
]);

// Whether the picture cut between two moments (anyone may be anywhere after).
export const cutBetween = (tl: CourtTimeline, a: number, b: number) =>
	tl.cuts.some((c) => c > a && c <= b);

export const sampleTimes = (tl: CourtTimeline, step: number) => {
	const out: number[] = [];
	for (let t = 0; t <= tl.end; t += step) {
		out.push(t);
	}
	return out;
};

// Of long passes out to a man left open, how many his man is all but
// stood still through. (Before: one in two.)
export const OPEN_STOOD_MOST = 0.45;
