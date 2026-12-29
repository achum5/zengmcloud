import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";

// HOW MUCH THE 3D ASKS OF THIS DEVICE: ONE SETTING FOR ALL OF IT (Global
// Settings, "3D Quality"), the way a PC game has its graphics presets - picked
// once, kept on the device till it is picked again (Alex, 2026-12-29: Ben's
// iPhone 15 hot and losing its page). What each level leaves out is all here, in
// LEVELS; whatever of the 3D does heavy work reads its share of it (qualityHere),
// and none of it keeps a setting of its own. Only how a game is drawn, and when
// it is built: the game itself is the same one at every level.
//
// Its levels are made of what was found to work a phone hardest (a big league
// with college, 2026-12-29): a 3D game, everything at once; a game built with
// nobody watching it, two processors for a minute and more; the roster page, its
// team's day in 3D moving at the top of it, over one processor - an ordinary page
// 3 to 8% of one.

export const QUALITY_LEVELS = [
	"high",
	"medium",
	"low",
	"ultraLow",
	"off",
] as const;
export type QualityLevel = (typeof QUALITY_LEVELS)[number];
export type QualityPick = "auto" | QualityLevel;

export const QUALITY_NAMES: Record<QualityLevel, string> = {
	high: "High",
	medium: "Medium",
	low: "Low",
	ultraLow: "Ultra Low",
	off: "Off",
};

export type Quality = {
	// A game on the 3D court - or on the flat 2D one, nothing of it built.
	games3d: boolean;
	// 3D that comes on by itself on an ordinary page: the team's day, a
	// headline's play or scene, draft night's room. (What is asked for, a
	// highlight tapped, plays at every level.) A scene is drawn on the page
	// itself, and what it made there stays after it: its code, its canvases -
	// less room for the game opened next (Ben's iPhone, log EQ9TV6PP).
	pages3d: boolean;
	// Games built before anybody opens them, and the heads of the men in the
	// next ones.
	ahead: boolean;
	// The building round the court, its crowd, the benches and everybody
	// sitting or working there: all of it, drawn as the game goes; or drawn once,
	// as one picture round the court from then on (see gpu/still.ts); or none of it
	// (see arenaNone.ts COURT_ALONE).
	arena: "all" | "still" | "none";
	// The detail a game may climb to as it proves it has the room: all of it,
	// or no more than it begins on, or the barest there is (see detail.ts).
	detail: "climbs" | "lean" | "bare";
	// Frames a second (see pace.ts).
	fps: 60 | 30;
};

const ULTRA_LOW: Quality = {
	games3d: true,
	pages3d: false,
	ahead: false,
	arena: "none",
	detail: "bare",
	fps: 30,
};
const LEVELS: Record<QualityLevel, Quality> = {
	high: {
		games3d: true,
		pages3d: true,
		ahead: true,
		arena: "all",
		detail: "climbs",
		fps: 60,
	},
	medium: {
		games3d: true,
		pages3d: false,
		ahead: false,
		arena: "all",
		detail: "lean",
		fps: 60,
	},
	low: {
		games3d: true,
		pages3d: false,
		ahead: false,
		arena: "still",
		detail: "lean",
		fps: 60,
	},
	ultraLow: ULTRA_LOW,
	off: { ...ULTRA_LOW, games3d: false },
};

const KEY = "court3dQuality";
const isLevel = (v: unknown): v is QualityLevel =>
	(QUALITY_LEVELS as readonly unknown[]).includes(v);

export const qualityPick = (): QualityPick => {
	const v = safeLocalStorage.getItem(KEY);
	return isLevel(v) ? v : "auto";
};

// AUTO, A WEAKER PHONE LOWER: Low, one with little memory - an iPhone by its
// screen, none of that size ever made with more than 4 GB; another phone by what
// its browser says (Medium, one it says has some: a phone of 4 or of 6 GB). And
// Ultra Low, one that has shown it: its page lost with a 3D picture up on it, or
// a game being built (see buildFirst.ts THE PAGE GONE, builderRoom.ts GONE SO),
// twice within a week, till a week goes by without.
// (Once can be bad luck: the game makes room for itself then, for a day.) Never
// Off by itself: whether a game is watched in 3D at all is for whoever holds the
// phone.
const LOST_KEY = "court3dPagesLost";
const LOST_MS = 7 * 24 * 60 * 60 * 1000;
const LOST_TIMES = 2;
const SMALL_IPHONES = new Set([
	"320x568",
	"375x667",
	"414x736",
	"375x812",
	"414x896",
]);
const SMALL_GB = 2;
const SOME_GB = 4;

const lostLately = (): number[] => {
	try {
		const v = JSON.parse(safeLocalStorage.getItem(LOST_KEY) ?? "[]") as unknown;
		return Array.isArray(v)
			? v.filter(
					(at): at is number =>
						typeof at === "number" && Math.abs(Date.now() - at) < LOST_MS,
				)
			: [];
	} catch {
		return [];
	}
};
export const pageLost = () => {
	safeLocalStorage.setItem(
		LOST_KEY,
		JSON.stringify([...lostLately(), Date.now()].slice(-LOST_TIMES)),
	);
	changed();
};

const byFinger = () =>
	typeof matchMedia !== "undefined" && matchMedia("(pointer: coarse)").matches;
const phoneLevel = (): QualityLevel => {
	if (/iPhone/.test(navigator.userAgent)) {
		const sides = [screen.width, screen.height].sort((a, b) => a - b);
		return SMALL_IPHONES.has(sides.join("x")) ? "low" : "high";
	}
	const { deviceMemory: gb = Infinity } = navigator as {
		deviceMemory?: number;
	};
	return gb <= SMALL_GB ? "low" : gb <= SOME_GB ? "medium" : "high";
};
export const autoLevel = (): QualityLevel =>
	!byFinger()
		? "high"
		: lostLately().length >= LOST_TIMES
			? "ultraLow"
			: phoneLevel();

// The level here now. (Read many times a frame: worked out once, and again as
// it is picked.)
let level: QualityLevel | undefined;
export const qualityLevel = (): QualityLevel => {
	if (level === undefined) {
		const pick = qualityPick();
		level = pick === "auto" ? autoLevel() : pick;
	}
	return level;
};
export const qualityHere = (): Quality => LEVELS[qualityLevel()];

const told = new Set<() => void>();
const changed = () => {
	level = undefined;
	for (const tell of told) {
		tell();
	}
};
export const onQuality = (tell: () => void): (() => void) => {
	told.add(tell);
	return () => {
		told.delete(tell);
	};
};
export const setQuality = (pick: QualityPick) => {
	if (pick === "auto") {
		safeLocalStorage.removeItem(KEY);
	} else {
		safeLocalStorage.setItem(KEY, pick);
	}
	changed();
};
// (For the court on a thread of its own: this page's level, as the one picked
// there - none of the page to work Auto out by. See courtHost.ts settingsHere.)
export const qualityTold = (): [string, QualityLevel] => [KEY, qualityLevel()];
