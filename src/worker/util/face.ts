import { generate, type FaceConfig } from "facesjs";
import { idb } from "../db/index.ts";
import type { PlayerWithoutKey, Race } from "../../common/types.ts";
import { DEFAULT_JERSEY, PLAYER } from "../../common/constants.ts";
import g from "./g.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	applyFaceAgingHistory,
	applyRealisticFace,
	DRAWN_PARTS,
	faceStream,
	familySeed,
	inferRaceFromFace,
} from "./realisticFaces.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { registerGlobal } from "../../common/registerGlobal.ts";

// Did facesjs give a relative's face this feature fresh? By all of it, since a
// fresh one can be the same drawing at a size and angle of its own. A head and
// a body only by their drawing: the rest of theirs is always fresh.
const redrawn = (part: string, face: any, relative: any): boolean => {
	const [a, b] = [face[part], relative[part]];
	return part === "head" || part === "body"
		? a?.id !== b?.id
		: part === "hair" || JSON.stringify(a) !== JSON.stringify(b);
};

export const generateFace = (
	options:
		| {
				race?: Race;
				relative?: undefined;
				age?: number;
				pid?: number;
				// Weight for height, which sets the build.
				bmi?: number;
				relativeAge?: undefined;
		  }
		| {
				race?: undefined;
				relative?: FaceConfig;
				age?: number;
				pid?: number;
				bmi?: number;
				// How old the relative is in that face.
				relativeAge?: number;
		  } = {},
) => {
	let overrides: any;

	if (__SPORT === "baseball") {
		const [jersey, accessory] = DEFAULT_JERSEY.split(":");
		overrides = {
			jersey: {
				id: jersey,
			},
			accessories: {
				id: accessory,
			},
		};
	} else {
		overrides = {
			jersey: {
				id: DEFAULT_JERSEY,
			},
		};
	}

	if (__SPORT !== "basketball") {
		overrides.glasses = {
			id: "none",
		};
	}

	// Careful, because this can be called from the team editor before a league is created
	const gender = Object.hasOwn(g, "gender")
		? g.get("gender")
		: defaultGameAttributes.gender;

	const { age, pid, bmi, relativeAge, ...faceOptions } = options;

	// A relative's face is DEEP-COPIED from the player he is related to, and the
	// parts facesjs leaves alone are the whole point: same skin, same hair
	// colour, three quarters of the same features. Two things have to change
	// downstream because of that.
	//
	// The first is race. facesjs works out a relative's race by matching his
	// skin colour against its own palette, exactly - and the per-player colour
	// nudge below moves every face off that palette, so for any player in a
	// realistic-faces league the match fails and the son comes back with hair
	// drawn from a randomly-raced face. Reading the race back off the father's
	// skin and handing it to the age pass fixes the hair without handing it to
	// facesjs, which would make it regenerate the colours and lose the family.
	//
	// The second is the colour nudge itself: see `inherited` below.
	const inherited = faceOptions.relative !== undefined;
	const race =
		options.race ??
		(inherited ? inferRaceFromFace(faceOptions.relative!) : undefined);

	let face = generate(overrides, {
		gender,
		...faceOptions,
	});

	const allowEyeBlack = bySport({
		baseball: true, // Doesn't matter, gets replaced by hat
		basketball: false,
		football: true,
		hockey: false,
	});

	while (
		// Baseball hat is only for baseball
		(__SPORT !== "baseball" && face.accessories.id.startsWith("hat")) ||
		(!allowEyeBlack && face.accessories.id === "eye-black") ||
		face.accessories.id === "santa-hat"
	) {
		face = generate(overrides, {
			gender,
			...faceOptions,
		});
	}

	// Put the family's colours back. facesjs re-rolls skin and hair from the
	// palette whenever it can work out the relative's race, and whether it can
	// depends on whether the per-player nudge happened to round that particular
	// face onto an exact palette value - so a son inherited his father's skin
	// most of the time and a stranger's the rest of it. The colours a son gets
	// from his father ARE the resemblance; they are not left to a coin toss
	// inside the library.
	const relative = faceOptions.relative;
	if (relative) {
		if (relative.body?.color) {
			face.body.color = relative.body.color;
		}
		if (relative.hair?.color) {
			face.hair.color = relative.hair.color;
		}
	}

	// Age-aware features, style groups and per-player colors. Basketball only:
	// the style groups were classified by eye against a basketball league, and
	// the other sports cover their faces with helmets and hats anyway.
	// Same guard as gender above: this runs from the team editor before any
	// league exists, where g has nothing in it.
	const realisticFaces = Object.hasOwn(g, "realisticFaces")
		? g.get("realisticFaces")
		: defaultGameAttributes.realisticFaces;

	if (__SPORT === "basketball" && realisticFaces) {
		applyRealisticFace(face, {
			age: age ?? 25,
			race,
			pid,
			bmi,
			// A son keeps the features he got from his father. The ones facesjs
			// gave him fresh are drawn from the real faces like anyone's.
			inherited: relative
				? {
						redraw: ([...DRAWN_PARTS, "miscLine"] as const).filter((part) =>
							redrawn(part, face, relative),
						),
						fromAge: relativeAge,
					}
				: undefined,
		});
	}

	return face;
};

// A FACE BUILT AT ONE AGE, FOR A PLAYER WHO IS NOW ANOTHER.
//
// Players are generated as prospects and then developed for years - a whole
// league at creation, a draft class inside its own generator - and the face
// stayed the prospect's. Every new league opened on 34-year-olds with the
// beardless, unlined faces of nineteen-year-olds. This replays the years
// between, one at a time, with the same rules a played season uses, so the
// face arrives where a played career would have taken it. Nothing when the
// mode is off (facesjs ignores age anyway), when there is no face, or when
// there are no years to replay.
//
// `toAge` defaults to his age now. A draft prospect passes his age on draft
// day instead: classes are drawn up to three years ahead, and nothing ages a
// face while it waits in the pool (preseason only ages players on a roster or
// in free agency), so a face built for today was drafted looking three years
// younger than he was.
export const catchUpFace = (
	p: {
		face?: FaceConfig;
		born: { year: number };
		pid?: number;
		relatives?: { pid: number }[];
	},
	fromAge: number,
	toAge?: number,
) => {
	const realisticFaces = Object.hasOwn(g, "realisticFaces")
		? g.get("realisticFaces")
		: defaultGameAttributes.realisticFaces;
	if (__SPORT !== "basketball" || !realisticFaces || !p.face) {
		return;
	}
	const ageNow = g.get("season") - p.born.year;
	const targetAge = toAge ?? ageNow;
	// (The same age: only to be dressed by his own schedule - see settleFace.)
	if (
		!Number.isFinite(targetAge) ||
		targetAge < fromAge ||
		(targetAge === fromAge && p.pid === undefined)
	) {
		return;
	}
	applyFaceAgingHistory({
		face: p.face,
		rookieAge: fromAge,
		currentAge: targetAge,
		pid: p.pid,
		familyPid: familySeed(p.pid, p.relatives),
		race: inferRaceFromFace(p.face),
		// A replay that only exists to reach draft day (he is not older than
		// he was drawn yet) takes its randomness from the face itself rather
		// than from the league's stream. Drawing from the stream would shift
		// every random number the league draws after a class is generated -
		// every roster, every seeded test - for the sake of a face.
		rand: ageNow > fromAge ? faceStream() : makeSeededRandom(hashFace(p.face)),
	});
};

// A FACE BUILT FOR A DAY THAT HAS MOVED FURTHER OFF.
//
// A draft prospect's face is built for draft day (catchUpFace). One who goes
// to college instead (collegeLevel/setup.ts convertMadeUpClasses, which takes
// his ratings back to his age as well) would wear that older face through
// school and then age on top of it, arriving at the draft years older than
// he is. So it is drawn again at `toAge`, from itself - the same replay
// League Settings' face aging runs on a face that exists, starting where he
// is: his colours, eyes, nose, mouth and hair stay his, and the beard and
// lines are the ones his age would have. Only a face the game made up: a
// real player's may have been picked by hand from his photo. Seeded by the
// face, like a draft-day replay, so nothing else the league draws moves.
export const faceBackToAge = (
	p: {
		face?: FaceConfig;
		pid?: number;
		relatives?: { pid: number }[];
		real?: boolean;
		srID?: string;
	},
	builtForAge: number,
	toAge: number,
) => {
	const realisticFaces = Object.hasOwn(g, "realisticFaces")
		? g.get("realisticFaces")
		: defaultGameAttributes.realisticFaces;
	if (
		__SPORT !== "basketball" ||
		!realisticFaces ||
		!p.face ||
		p.real === true ||
		typeof p.srID === "string" ||
		!Number.isFinite(builtForAge) ||
		!Number.isFinite(toAge) ||
		toAge >= builtForAge
	) {
		return;
	}
	applyFaceAgingHistory({
		face: p.face,
		rookieAge: toAge,
		currentAge: toAge,
		grownTo: builtForAge,
		pid: p.pid,
		familyPid: familySeed(p.pid, p.relatives),
		race: inferRaceFromFace(p.face),
		rand: makeSeededRandom(hashFace(p.face)),
	});
};

// A FACE DRAWN BEFORE ITS PLAYER HAD AN ID, made his.
//
// Everything age does to a face goes by the player's id, and a generated
// player has none until his row is saved. Drawn without one, he is dressed as
// somebody his age rather than as himself: with a beard his own schedule never
// grows, or with the straight mouth he would have given up two seasons ago -
// and since a face only changes the season its schedule says so, he would stay
// that way. So as soon as he is saved, and before anybody has seen him, he is
// dressed again at the same age by his own schedule. Only a face the game made
// up. Nothing the league draws moves: with an id, no dice are rolled.
export const settleFace = (p: {
	face?: FaceConfig;
	born: { year: number };
	draft: { year: number };
	tid: number;
	pid?: number;
	relatives?: { pid: number }[];
	real?: boolean;
	srID?: string;
}) => {
	const realisticFaces = Object.hasOwn(g, "realisticFaces")
		? g.get("realisticFaces")
		: defaultGameAttributes.realisticFaces;
	if (
		__SPORT !== "basketball" ||
		!realisticFaces ||
		!p.face ||
		p.pid === undefined ||
		p.real === true ||
		typeof p.srID === "string"
	) {
		return;
	}
	// A prospect's face is built for draft day (see catchUpFace).
	const age =
		(p.tid === PLAYER.UNDRAFTED ? p.draft.year : g.get("season")) - p.born.year;
	if (!Number.isFinite(age)) {
		return;
	}
	applyFaceAgingHistory({
		face: p.face,
		rookieAge: age,
		currentAge: age,
		pid: p.pid,
		familyPid: familySeed(p.pid, p.relatives),
		race: inferRaceFromFace(p.face),
		rand: makeSeededRandom(hashFace(p.face)),
	});
};

// FNV-1a over the face's JSON: a stable seed that depends on nothing but the
// face.
const hashFace = (face: FaceConfig): number => {
	const text = JSON.stringify(face);
	let hash = 2166136261;
	for (let i = 0; i < text.length; i++) {
		hash ^= text.charCodeAt(i);
		hash = Math.imul(hash, 16777619);
	}
	return hash >>> 0;
};

export const upgradeFace = async (p: PlayerWithoutKey) => {
	// TEMP DISABLE WITH ESLINT 9 UPGRADE eslint-disable-next-line @typescript-eslint/strict-boolean-expressions
	if (!p.face || !p.face.accessories) {
		// @ts-expect-error
		p.face2 = p.face;
		// His own age and id, so a face made on the fly for a 33-year-old is
		// a 33-year-old's.
		p.face = generateFace({
			age: Object.hasOwn(g, "season")
				? g.get("season") - p.born.year
				: undefined,
			pid: p.pid,
		});
		await idb.cache.players.put(p);
	}
};

registerGlobal({
	face: {
		generate: generateFace,
	},
});
