import { pen2d, canvasHere, type PicCanvas, makeCanvas } from "../canvases.ts";
import { useEffect, useMemo, useState } from "react";
import { type CrewMember, TABLE_SEATS } from "../crew.ts";
import { logoPicture } from "../logoPicture.ts";
import type { Venue } from "../scene.ts";
import { GYM_STYLE, gymLook, hallOf, paintScore } from "./gymScene.ts";
import {
	loadRoom,
	paintRoomOn,
	type RoomData,
	type RoomStyle,
} from "./room.ts";

// A SCRIMMAGE IN THE TEAM'S OWN GYM (an intrasquad game - see the worker's
// simIntrasquadGame): the game played in the practice gym its days at
// practice are in (see gymScene.ts), in place of its arena - its court on
// the gym's polished floor, the game's own baskets stood on it, its pads in
// the team's colors, its name, its logo and a banner for each title it won
// on its walls; the hall set out for a game (see gym.py GAME): the two
// squads' benches along the far sideline where the game sits its men, a
// folding scorer's table between them, a table of water by each. Nobody in
// the building - no crowd, no stands, no board over the floor.
//
// The cameras are the game's own. Those up in an arena's stands are out
// past the gym's walls: what of it is between them and its floor - its near
// wall, its roof and all that hangs from it - is left out (see room.ts
// RoomStyle.cut), so the floor and all round it are seen as a game is in an
// arena. Those in close are in the hall, and see all of it.

// What the box score says of the gym (see simIntrasquadGame): whose it is,
// as its walls show it, and the seasons it won it all.
export type PracticeGym = {
	tid: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	titles: number[];
};
export const practiceGymOf = (boxScore: unknown): PracticeGym | undefined => {
	const g = (boxScore as { practiceGym?: PracticeGym } | undefined)
		?.practiceGym;
	return g && typeof g.tid === "number"
		? { ...g, titles: Array.isArray(g.titles) ? g.titles : [] }
		: undefined;
};

// The hall set out for a game (see gym.py GAME).
export const GYM_GAME = "gym-game";
// Its open middle: in from its walls past their pads and the columns its
// trusses stand on, and up to under the lowest of what hangs from its roof
// (its ducts' vents - gym.py).
const CUT_IN = 1;
const CUT_TOP = 22;
export const GYM_GAME_STYLE: RoomStyle = {
	...GYM_STYLE,
	cut: (anchors) => {
		const [x0, x1, y0, y1] = hallOf(anchors).box;
		return [x0 + CUT_IN, x1 - CUT_IN, y0 + CUT_IN, y1 - CUT_IN, -1, CUT_TOP];
	},
};

const noop = () => {};

// The game on its scoreboard: the clock to the second (its last minute
// too: "0:45" - a picture sent to the card once a second, not ten times),
// out once a period is over; the period by its number.
const wallClock = (clock: string): string => {
	if (/^\d{1,2}:\d\d$/.test(clock)) {
		return clock;
	}
	const tenths = /^(\d{1,2})\.\d$/.exec(clock);
	if (tenths) {
		return `0:${tenths[1]!.padStart(2, "0")}`;
	}
	return /^(FINAL|END|HALF)/.test(clock) ? "0:00" : "";
};
const wallPeriod = (period: string): string =>
	/^Q\d+$/.test(period) ? period.slice(1) : period;

// Who works a game in it: the officials, the coaches, the trainers - and,
// of those at an arena's scorer's table, the two in its chairs (see gym.py
// GAME), the clock and the book. No photographers, no show, no moppers, no
// dancers.
const GYM_CREW = new Set<CrewMember["role"]>([
	"ref",
	"coach",
	"assistant",
	"trainer",
]);
const GYM_TABLE = new Set([TABLE_SEATS[1], TABLE_SEATS[2]]);
export const inGym = (m: CrewMember): boolean =>
	GYM_CREW.has(m.role) ||
	(m.role === "table" && GYM_TABLE.has(TABLE_SEATS[-41 - m.pid]));

// THE GYM FOR A GAME, as the court draws it (see scene.ts Venue): its room
// fetched, painted for the team, once - none, till it is (or never, off the
// graphics card: `on`).
export const useGymVenue = (
	gym: PracticeGym | undefined,
	on: boolean,
): Venue | undefined => {
	const key = gym && on ? JSON.stringify(gym) : undefined;
	const [data, setData] = useState<RoomData>();
	useEffect(() => {
		if (key === undefined) {
			return;
		}
		let alive = true;
		void loadRoom(GYM_GAME).then((d) => {
			if (alive && d) {
				setData(d);
			}
		});
		return () => {
			alive = false;
		};
	}, [key]);
	// (Its logo up on its walls, once it is in.)
	const url = gym?.imgURL ?? gym?.imgURLSmall;
	const [logo, setLogo] = useState<{
		url: string;
		pic: PicCanvas | undefined;
	}>();
	useEffect(() => {
		if (key === undefined || !url) {
			return;
		}
		let alive = true;
		void logoPicture(url, 256).then((pic) => {
			if (alive) {
				setLogo({ url, pic });
			}
		});
		return () => {
			alive = false;
		};
	}, [key, url]);
	const pic = logo && logo.url === url ? logo.pic : undefined;
	return useMemo((): Venue | undefined => {
		if (key === undefined || !gym) {
			return undefined;
		}
		// (Till it is in: nothing - under black, waited for: see gpu/scene.ts
		// Scene.coming.)
		if (!data) {
			return {
				floor: noop,
				items: () => [],
				court: true,
				bench: true,
				room: () => false,
				roomOver: noop,
			};
		}
		const look = gymLook({
			room: data.room,
			team: gym,
			logo: pic,
			titles: gym.titles,
			day: "practice",
			seed: `scrimmage|${gym.tid}`,
		});
		// Its scoreboard showing the game: painted again when what it shows
		// changes, put over its picture on the card (see RoomLook.patch).
		// (The first squad's the home side of it.)
		const screen = data.room.slots.find((sl) => sl.kind === "screen");
		const sheet = screen && canvasHere() ? makeCanvas() : undefined;
		const g = sheet && pen2d(sheet);
		let board: Venue["board"];
		if (screen && sheet && g) {
			sheet.width = screen.w;
			sheet.height = screen.h;
			const patch = { x: screen.x, y: screen.y, pic: sheet, v: 0 };
			look.patch = patch;
			let said = "";
			board = (score, clock, period) => {
				const shown = {
					home: score?.[1] ?? 0,
					guest: score?.[0] ?? 0,
					clock: wallClock(clock),
					period: wallPeriod(period),
				};
				const key = `${shown.home}|${shown.guest}|${shown.clock}|${shown.period}`;
				if (key === said) {
					return;
				}
				said = key;
				paintScore(g, { x: 0, y: 0, w: screen.w, h: screen.h }, true, shown);
				patch.v += 1;
			};
		}
		return {
			floor: noop,
			items: () => [],
			// (Its floor, the court on it; then, over what is laid on that,
			// the rest of it - the game's baskets in it, its benches.)
			court: true,
			bench: true,
			...(board ? { board } : {}),
			shine: 1.8,
			room: (gl, cam, W, H, floor) =>
				paintRoomOn(gl, cam, data, GYM_GAME_STYLE, look, W, H, { floor }),
			roomOver: (gl, cam, W, H) => {
				paintRoomOn(gl, cam, data, GYM_GAME_STYLE, look, W, H, "rest");
			},
			// (Rows of white lamps and daylight: as it is.)
			tint: [1, 1, 1],
		};
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [key, data, pic]);
};
