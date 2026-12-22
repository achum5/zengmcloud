import type { Authored } from "./authored.ts";
import { held, lookFor, seenOf, settling } from "./camerawork.ts";
import type { CrewMember } from "./crew.ts";
import type { CourtTimeline } from "./director.ts";
import type { Kid } from "./draftKin.ts";
import { withBody, type PlayerState } from "./evaluate.ts";
import {
	boardCam,
	castState,
	familyOf,
	groundAt,
	kinAt,
	kinOf,
	mix3,
	NO_BALL,
	OPENING,
	OPENING_LOOK,
	OPENING_WIDTH,
	placesOf,
	podiumCam,
	shotOf,
	takeOf,
	type Beat,
	type Cam,
	type DraftPlaces,
	type DraftRoom,
	type DraftTable,
	type DraftTake,
} from "./draftStage.ts";
import { WAITING } from "./mood.ts";
import { bodyOf, type Body } from "./poses.ts";

// THE ROOM BETWEEN PICKS (see draftStage.ts for the room, ClockStage.tsx for
// the page): a team on the clock, its colors on the LED wall and under the
// board, the podium empty - and the cameras up at the board from the floor,
// up to the wall, in on the best still on the board, sat at their families'
// tables, and round the room. The same tables, the same families, as when
// each one's name is read (see takeOf). Round and round till the pick is in.

export const CLOCK_LOOP = 32_000;
// The room (or a pick's scene) asked of the worker at once, and again after
// so long each time it can't be had - the worker can be in the middle of a
// pick, or of a league mate's coming in - before it is given up on.
export const ASK_AGAIN_MS = [0, 800, 2500, 6000];
// How long it runs: as long as anybody will be on the clock.
const CLOCK_MS = 6 * 60 * 60 * 1000;

export type ClockShot =
	| { kind: "board"; side: -1 | 0 | 1 }
	| { kind: "room"; side: -1 | 0 | 1 }
	| { kind: "wall" }
	| { kind: "podium" }
	| { kind: "prospect"; i: number };

// What the cameras are on at t (and from when to when, in the loop), with
// so many prospects to go to.
export const clockShotAt = (
	t: number,
	prospects: number,
): { shot: ClockShot; t0: number; t1: number } => {
	const loop = Math.floor(t / CLOCK_LOOP);
	const u = t - loop * CLOCK_LOOP;
	const side = loop % 2 === 0 ? 1 : -1;
	if (u < 7000) {
		const board = ([-1, 0, 1] as const)[loop % 3] ?? 0;
		return { shot: { kind: "board", side: board }, t0: 0, t1: 7000 };
	}
	if (u < 12_500) {
		return { shot: { kind: "wall" }, t0: 7000, t1: 12_500 };
	}
	if (u < 19_000) {
		return {
			shot: prospects > 0 ? { kind: "prospect", i: 0 } : { kind: "podium" },
			t0: 12_500,
			t1: 19_000,
		};
	}
	if (u < 25_500) {
		return {
			shot: prospects > 1 ? { kind: "prospect", i: 1 } : { kind: "podium" },
			t0: 19_000,
			t1: 25_500,
		};
	}
	return { shot: { kind: "room", side }, t0: 25_500, t1: CLOCK_LOOP };
};

// (And what his family takes after: see draftKin.ts.)
export type ClockProspect = { pid: number } & Kid;
type Seated = {
	pid: number;
	kid: Kid;
	table: DraftTable;
	take: DraftTake;
	g: DraftPlaces;
	k: number;
};

const sitting = (pid: number, at: DraftPlaces["seat"], t: number) =>
	castState(
		pid,
		[{ t0: 0, t1: Infinity, at, yaw: at.yaw, anim: "chairSit" } as Beat],
		t,
		groundAt,
	);

export const stageOnTheClock = (
	prospects: ClockProspect[],
): Pick<
	Authored,
	"show" | "ms" | "moment" | "aim" | "crew" | "cast" | "castAt" | "mood"
> & {
	room: DraftRoom;
	seated: number[];
} => {
	// Each at his own table - two of them at most, and not two at one.
	const seated: Seated[] = [];
	// (Those of their families who are in the game themselves, sat already.)
	const there = new Set<number>();
	for (const p of prospects) {
		const { pid, ...like } = p;
		// (A brother of his still on the board himself is at a table of his
		// own, not at his; and nobody at two tables - their father at the
		// first of his sons', nobody in his place at the other's.)
		const mine = like.real?.filter(
			(r) => !prospects.some((q) => q.pid === r.pid),
		);
		const kid: Kid = mine
			? {
					...like,
					real: mine.filter((r) => !there.has(r.pid)),
					...(mine.some((r) => r.who === "dad" && there.has(r.pid))
						? { noDad: true as const }
						: {}),
				}
			: like;
		const table = kinAt(takeOf(pid), kid);
		const { take } = table;
		const g = placesOf(take);
		if (
			seated.some((s) => s.g.table.x === g.table.x && s.g.table.y === g.table.y)
		) {
			continue;
		}
		seated.push({ pid, kid, table, take, g, k: seated.length });
		for (const r of [table.hugger, table.other, ...table.guests]) {
			if (r) {
				there.add(r.pid);
			}
		}
		if (seated.length === 2) {
			break;
		}
	}
	// His family round him (see kinOf): their own pids, a family apart.
	const kinPid = (k: number, j: number) => -210 - 10 * k - j;
	const cast: CrewMember[] = seated.flatMap((s) => [
		kinOf(s.take.hugger, s.pid, s.kid, kinPid(s.k, 0), s.table.hugger),
		...(s.take.other === "none"
			? []
			: [kinOf(s.take.other, s.pid, s.kid, kinPid(s.k, 1), s.table.other)]),
	]);

	// (Their own bodies, as the picture asks for them with them.)
	const bodies = new Map<number, Body>();
	const cameraAt = (t: number, narrow: boolean): Cam => {
		const k = narrow ? 0.82 : 1;
		const { shot, t0, t1 } = clockShotAt(t, seated.length);
		const u = settling(((t % CLOCK_LOOP) - t0) / (t1 - t0));
		if (shot.kind === "board") {
			// Up at the board from the floor, the team on the clock under it -
			// or up at the wall, or its tower.
			return boardCam(shot.side, u, k);
		}
		if (shot.kind === "room") {
			// From high in the stands at the back: down the middle, or a
			// corner of it.
			const [from, to] = OPENING[shot.side];
			return {
				at: mix3(from, to, u),
				look: OPENING_LOOK,
				width: (OPENING_WIDTH + 4 - 8 * u) * k,
			};
		}
		if (shot.kind === "wall") {
			// Up at the wall: the team's logo the size of a house.
			return {
				at: mix3({ x: 45, y: 30, z: 9 }, { x: 49, y: 25, z: 10 }, u),
				look: { x: 47, y: -10, z: 13.5 },
				width: (52 - 5 * u) * k,
			};
		}
		if (shot.kind === "podium") {
			return podiumCam(1, u, k);
		}
		// In on him at his table, across it - as when his name is read.
		const { g, pid } = seated[shot.i]!;
		const h = seenOf(sitting(pid, g.seat, t), bodies.get(pid) ?? bodyOf()).head;
		const width = (7.6 - 0.9 * u) * k;
		return {
			at: { x: g.tableCam.x, y: g.tableCam.y, z: 5.2 },
			// (Room by him, for his family.)
			look: {
				x: h.x + (g.table.x - h.x) * 0.2,
				y: h.y,
				z: lookFor(h.z, width, narrow),
			},
			width,
		};
	};

	const tl: CourtTimeline = {
		tracks: new Map(),
		ball: [],
		fx: [],
		beats: [],
		poss: [[0, 1]],
		cuts: [],
		shots: [],
		tension: [],
		fast: [],
		warmup: true,
		end: CLOCK_MS,
	};

	return {
		show: { tl, parts: [tl] },
		ms: CLOCK_MS,
		moment: (t, bodyFor) => ({
			t,
			players: seated.map((s) => {
				const body = bodyFor(s.pid);
				bodies.set(s.pid, body);
				return withBody(sitting(s.pid, s.g.seat, t), body);
			}),
			ball: NO_BALL,
		}),
		aim: (t, narrow) => shotOf(held(cameraAt(t, narrow), t)),
		crew: () => false,
		cast,
		castAt: (t) =>
			seated.flatMap((s): PlayerState[] => [
				sitting(kinPid(s.k, 0), s.g.kinSeat, t),
				...(s.take.other === "none"
					? []
					: [sitting(kinPid(s.k, 1), s.g.otherSeat, t)]),
			]),
		mood: () => WAITING,
		room: {
			families: seated.map((s) => familyOf(s.g, s.pid, s.kid, s.table.guests)),
			upAt: () => false,
			clapAt: () => false,
			jetFrom: Infinity,
			calledAt: Infinity,
		},
		seated: seated.map((s) => s.pid),
	};
};
