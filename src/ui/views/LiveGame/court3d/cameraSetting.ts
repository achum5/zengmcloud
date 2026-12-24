import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";

// HOW THE CAMERA SHOWS THE GAME, as whoever is watching likes it - kept on
// this device (see the settings beside the court's controls), never sent to
// anybody else watching along: it changes what is drawn here, nothing of
// the game itself.
//
// `spot`: where the camera stands (see cameraView.ts): a TV broadcast's own
// game camera, unless a seat in the building is picked. TV's can be moved
// (`tweaks`): higher or lower, further back or in, round the floor, in
// closer or out (`lens`: 1 as the spot has it), and whether it goes round
// to whichever end the ball is at.
//
// `follow`: what the camera keeps in the picture - the play, or one man
// (his pid), in close on him wherever he goes.
//
// `seat`: where in the building the seat picked is, for "seat" - watching
// from it: its place (feet, see geometry.ts), so in any other building it is
// the seat nearest there (see seatMap.ts nearestSeat). `ticket`: what it was
// picked as, "101|AA|5" - two real rows can have the one here between them.
export const CAMERA_SPOTS = ["tv", "seat"] as const;
export type CameraSpot = (typeof CAMERA_SPOTS)[number];
export type CameraTweak = {
	height?: number;
	back?: number;
	around?: number;
	lens?: number;
	ends?: boolean;
};
export type CameraSettings = {
	spot: CameraSpot;
	tweaks: Partial<Record<CameraSpot, CameraTweak>>;
	follow?: number;
	seat?: SeatPlace;
	ticket?: string;
};
export type SeatPlace = readonly [x: number, y: number, z: number];
// (None picked yet: at midcourt, a dozen rows up, the TV camera's side.)
export const FIRST_SEAT: SeatPlace = [47, 86, 14];
export const CAMERA_DEFAULTS: CameraSettings = {
	spot: "tv",
	tweaks: {},
};
// How far in or out.
export const CAMERA_LENS = { min: 0.5, max: 3, step: 0.05 } as const;
// How far each may be moved (feet, degrees): from down at courtside to up
// over the stands, from out over the floor to a broadcast's own camera (on
// any side but the near one, to the front of the upper deck: see
// cameraView.ts backMost), all the way round.
export const CAMERA_HEIGHT = { min: 4, max: 90, step: 1 } as const;
export const CAMERA_BACK = { min: -30, max: 110, step: 1 } as const;
export const CAMERA_AROUND = { min: -180, max: 180, step: 5 } as const;

const KEY = "court3dCamera";

const num = (
	v: unknown,
	range: { min: number; max: number },
): number | undefined =>
	typeof v === "number" && Number.isFinite(v)
		? Math.min(range.max, Math.max(range.min, v))
		: undefined;

const parseTweak = (value: unknown): CameraTweak | undefined => {
	if (!value || typeof value !== "object") {
		return undefined;
	}
	const v = value as Record<keyof CameraTweak, unknown>;
	const out: CameraTweak = {};
	const height = num(v.height, CAMERA_HEIGHT);
	const back = num(v.back, CAMERA_BACK);
	const around = num(v.around, CAMERA_AROUND);
	const lens = num(v.lens, CAMERA_LENS);
	if (height !== undefined) {
		out.height = height;
	}
	if (back !== undefined) {
		out.back = back;
	}
	if (around !== undefined) {
		out.around = around;
	}
	if (lens !== undefined) {
		out.lens = lens;
	}
	if (typeof v.ends === "boolean") {
		out.ends = v.ends;
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

const parseSeat = (value: unknown): SeatPlace | undefined =>
	Array.isArray(value) &&
	value.length === 3 &&
	value.every((v) => typeof v === "number" && Math.abs(v) < 1000)
		? (value as unknown as SeatPlace)
		: undefined;

export const parseCamera = (value: unknown): CameraSettings => {
	const v = (value ?? {}) as Partial<Record<keyof CameraSettings, unknown>>;
	const spot = CAMERA_SPOTS.includes(v.spot as CameraSpot)
		? (v.spot as CameraSpot)
		: CAMERA_DEFAULTS.spot;
	const tweaks: CameraSettings["tweaks"] = {};
	if (v.tweaks && typeof v.tweaks === "object") {
		for (const s of CAMERA_SPOTS) {
			const t = parseTweak((v.tweaks as Record<string, unknown>)[s]);
			if (t) {
				tweaks[s] = t;
			}
		}
	}
	const seat = parseSeat(v.seat);
	return {
		spot,
		tweaks,
		...(typeof v.follow === "number" && Number.isInteger(v.follow)
			? { follow: v.follow }
			: {}),
		...(seat && { seat }),
		...(seat && typeof v.ticket === "string" && v.ticket.length < 60
			? { ticket: v.ticket }
			: {}),
	};
};

// WHAT IS SAVED: only what whoever is watching has picked, so that the rest
// is whatever the game's own is by then - not what it was the day something
// else was changed. (A spot there is none of any more: TV's.)
type Picked = Partial<CameraSettings>;

// (Read once and kept: the court asks every frame.)
let picked: Picked | undefined;
let now: CameraSettings | undefined;
const heard = new Set<(settings: CameraSettings) => void>();
const getPicked = (): Picked => {
	if (!picked) {
		try {
			const raw = safeLocalStorage.getItem(KEY);
			const saved: unknown = raw ? JSON.parse(raw) : undefined;
			picked = saved && typeof saved === "object" ? saved : {};
		} catch {
			picked = {};
		}
	}
	return picked;
};
export const getCamera = (): CameraSettings => {
	now ??= parseCamera(getPicked());
	return now;
};
export const setCamera = (settings: Partial<CameraSettings>) => {
	// (Following nobody: `undefined`, which is not saved.)
	picked = { ...getPicked(), ...settings };
	now = parseCamera(picked);
	try {
		safeLocalStorage.setItem(KEY, JSON.stringify(picked));
	} catch {
		// (Kept for this visit all the same.)
	}
	for (const f of heard) {
		f(now);
	}
};
// One spot moved (or, `undefined`, put back where it was).
export const tweakCamera = (
	spot: CameraSpot,
	tweak: CameraTweak | undefined,
) => {
	const tweaks = { ...getCamera().tweaks };
	if (tweak) {
		tweaks[spot] = { ...tweaks[spot], ...tweak };
	} else {
		delete tweaks[spot];
	}
	setCamera({ tweaks });
};
// The camera as it is, for the 3D log (see runLog.ts): where it stands,
// how it is moved from there, how far in, whom it follows.
export const cameraText = (c: CameraSettings): string => {
	const t = c.tweaks[c.spot];
	const moved = t
		? [
				t.height === undefined ? "" : `height ${t.height}`,
				t.back === undefined ? "" : `back ${t.back}`,
				t.around === undefined ? "" : `round ${t.around}`,
				t.lens === undefined ? "" : `lens ${t.lens}`,
				t.ends === undefined ? "" : t.ends ? "to the ball's end" : "one end",
			].filter((x) => x !== "")
		: [];
	return [
		`camera ${c.spot}${moved.length > 0 ? ` (${moved.join(", ")})` : ""}`,
		...(c.follow === undefined ? [] : ["on one man"]),
	].join(", ");
};
// Told whenever it changes (the settings under the gear show it).
export const onCamera = (f: (settings: CameraSettings) => void) => {
	heard.add(f);
	return () => {
		heard.delete(f);
	};
};
