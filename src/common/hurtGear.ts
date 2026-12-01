// WHAT HE HAS BEEN HURT LATELY, for the gear he comes back in (see court3d
// figure.ts hurtGear, which decides what - a sleeve on a knee, tape round a
// wrist, a mask over a broken nose - and for how long).
//
// Worked out as a game is played and kept with its replay (ReplayLooks), so
// a game already played never changes.

export type HurtPart =
	| "knee"
	| "ankle"
	| "thigh"
	| "calf"
	| "wrist"
	| "hand"
	| "elbow"
	| "arm"
	| "shoulder"
	| "nose"
	| "eye";

export type Hurt = {
	part: HurtPart;
	// Which of his injuries it was (the same side of him each time it is
	// asked), the games it kept him out, and how many seasons ago.
	n: number;
	games: number;
	ago: number;
	// He is playing through it tonight.
	now?: true;
};

// The part of him an injury is to, from its name (a league may have its own
// list of them): none for one nothing is worn for.
const PARTS: [RegExp, HurtPart][] = [
	[/knee|\b[amp]cl\b|meniscus|patell/i, "knee"],
	[/ankle|achilles|peroneal/i, "ankle"],
	[/hamstring|quadriceps|\bquad\b|groin|thigh/i, "thigh"],
	[/calf|shin/i, "calf"],
	[/wrist/i, "wrist"],
	[/hand|finger|thumb/i, "hand"],
	[/elbow/i, "elbow"],
	[/\barm\b|bicep|tricep/i, "arm"],
	[/shoulder|rotator cuff|collarbone/i, "shoulder"],
	[/nose|orbital|cheekbone|facial/i, "nose"],
	[/\beye(lid)?\b/i, "eye"],
];
export const hurtPartOf = (type: string): HurtPart | undefined =>
	PARTS.find(([words]) => words.test(type))?.[1];

// How many of them are kept: his latest.
const KEPT = 6;

// His injuries of this season and the last that something is worn for -
// and an eye injury of any year (some keep the goggles for good) - oldest
// first. Not one he picked up in the game being played: `injury` still has
// all its games to run.
export const hurtsOf = (
	p: {
		injury?: { type: string; gamesRemaining: number };
		injuries?: { season: number; games: number; type: string }[];
	},
	season: number,
): Hurt[] | undefined => {
	const injuries = p.injuries ?? [];
	const out: Hurt[] = [];
	let eye = false;
	for (let n = injuries.length - 1; n >= 0 && out.length < KEPT; n--) {
		const hurt = injuries[n]!;
		const ago = season - hurt.season;
		const part = hurtPartOf(hurt.type);
		if (!part || ago < 0 || (ago > 1 && (part !== "eye" || eye))) {
			continue;
		}
		const latest = n === injuries.length - 1 && p.injury?.type === hurt.type;
		const left = latest ? (p.injury?.gamesRemaining ?? 0) : 0;
		if (latest && left >= hurt.games && hurt.games > 0) {
			continue;
		}
		if (part === "eye") {
			eye = true;
		}
		out.push({
			part,
			n,
			games: Math.round(hurt.games),
			ago,
			...(left > 0 ? { now: true as const } : {}),
		});
	}
	return out.length > 0 ? out.reverse() : undefined;
};
