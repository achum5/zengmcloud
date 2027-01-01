import { makeCourtRng } from "../../courtRng.ts";
import { crewBody } from "../crew.ts";
import { BASKETS, filmed, seenOf } from "../camerawork.ts";
import { castState, shotOf } from "../draftStage.ts";
import { BALL_R, COURT_H, COURT_W } from "../geometry.ts";
import { withBody, type BallState } from "../evaluate.ts";
import { kitsFor, type Look } from "../dress.ts";
import { lightness } from "../colors.ts";
import { stageDrills, WARMUP_MS, warmupAt, type Drill } from "../pregame.ts";
import { bodyOf, type Body } from "../poses.ts";
import {
	across,
	byDark,
	coachesOf,
	DAY_LOOP,
	DAY_MS,
	loopBeats,
	worthOf,
	type Staged,
	type Take,
} from "./stageKit.ts";

// THE TEAM'S SHOOTAROUND, the morning of a game: on the arena's own floor
// (the building the game draws, nobody in its seats), in its practice
// gear - half of them at each basket, an assistant coach under each rim
// taking every shot out of the net and feeding the next man on his spot, a
// guard or two out toward half court on their handle (the warm-ups' own
// drills: see pregame.ts), the head coach stood at the sideline watching.

export type ShootPlayer = {
	pid: number;
	pos?: string;
	hurt: boolean;
};
export type ShootTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};

// How many shoot at an end, at the most (the rest on their handle), and
// how many of those.
const SHOOTERS = 6;
const HANDLERS = 2;
const GUARD: Record<string, number> = { PG: 0, G: 1, SG: 2 };

// Balls left lying by the baskets' stands and the benches.
const LOOSE: [number, number][] = [
	[-2.6, COURT_H / 2 - 5.5],
	[-3.4, COURT_H / 2 + 6.2],
	[COURT_W + 2.8, COURT_H / 2 + 5.0],
	[COURT_W / 2 - 9, -3.2],
];

export const stageShootaround = ({
	players,
	team,
	seed,
}: {
	players: ShootPlayer[];
	team: ShootTeam;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`shootaround|${seed}`);
	// Who is out there: everybody fit, half at each end - as they come, so
	// each end has its big men and its guards.
	const fit = players
		.filter((p) => !p.hurt)
		.map((p) => ({ p, r: rng() }))
		.toSorted((a, b) => a.r - b.r)
		.map(({ p }) => p)
		.slice(0, 2 * (SHOOTERS + HANDLERS));
	// (An assistant under each rim, one to a side of the floor - in a
	// T-shirt and shorts, working; the head coach as he is at practice.)
	const cast = [
		coachesOf(team, 0)[0]!,
		...coachesOf(team, 4, { sleeves: "short", plain: true }).slice(1),
	];
	const drills: Drill[] = ([0, 1] as const).map((end) => {
		const mine = fit.filter((_, i) => i % 2 === end);
		const handlers =
			mine.length > 4
				? mine
						.toSorted(
							(a, b) =>
								(GUARD[(a.pos ?? "").toUpperCase()] ?? 9) -
								(GUARD[(b.pos ?? "").toUpperCase()] ?? 9),
						)
						.slice(0, Math.min(HANDLERS, mine.length - 4))
				: [];
		return {
			team: end,
			feeders: [-61 - end * 2, -62 - end * 2],
			shooters: mine.filter((p) => !handlers.includes(p)).map((p) => p.pid),
			handlers: handlers.map((p) => p.pid),
		};
	});
	let n = 0;
	for (const ch of seed) {
		n = (n * 31 + ch.charCodeAt(0)) | 0;
	}
	const warm = stageDrills(drills, Math.abs(n) % 100_000);

	// The head coach at the sideline in front of his bench, watching one end
	// and then the other.
	// (At half court: between the men on their handle, clear of them.)
	const coachAt = { x: COURT_W / 2, y: 1.8 };
	const coachBeats = loopBeats(coachAt, Math.PI / 2, [
		["crossed", 16_000],
		["hips", 7000],
		["crossed", 12_000],
		["talk", 5000],
		["crossed", 9000],
	]);
	const castBody = new Map(cast.map((m) => [m.pid, crewBody(m)]));

	// (Everybody in it at a time, worked out once a frame: the men and the
	// coaches under the rims are the same drills'.)
	let kept: { t: number; at: ReturnType<typeof warmupAt> } | undefined;
	const drillsAt = (time: number, bodyFor: (pid: number) => Body) => {
		const t = time % WARMUP_MS;
		if (kept?.t !== t) {
			kept = {
				t,
				at: warmupAt(warm, t, (pid) => castBody.get(pid) ?? bodyFor(pid)),
			};
		}
		return kept.at;
	};
	let bodies: ((pid: number) => Body) | undefined;
	const loose: BallState[] = LOOSE.map(([x, y]) => ({ x, y, z: BALL_R }));

	// THE CAMERAS, round the loop (as long as the drills, so they start
	// again on a cut): the whole empty building from up in its corner; down
	// at the floor by one basket; from up behind the other, off to the side
	// of its stand; the head coach at the sideline; the length of the floor
	// from the side. (Each from wherever nobody is stood in its way - see
	// clearest.)
	const mid = { x: COURT_W / 2, y: COURT_H / 2 };
	const takes: Take[] = [
		{
			ms: 12_000,
			cam: across(
				{ x: -24, y: COURT_H + 58, z: 50 },
				{ x: -14, y: COURT_H + 62, z: 48 },
				{ x: mid.x - 4, y: mid.y - 6, z: 4 },
				150,
				138,
			),
		},
		{
			ms: 12_000,
			cam: [
				across(
					{ x: 33, y: COURT_H + 5, z: 5.4 },
					{ x: 28, y: COURT_H + 4, z: 5.2 },
					{ x: 9, y: mid.y - 2, z: 6.2 },
					46,
					42,
				),
				across(
					{ x: 37, y: COURT_H + 9, z: 6 },
					{ x: 32, y: COURT_H + 8, z: 5.8 },
					{ x: 9, y: mid.y - 2, z: 6 },
					50,
					46,
				),
				across(
					{ x: 43, y: COURT_H + 6, z: 5.6 },
					{ x: 38, y: COURT_H + 5, z: 5.4 },
					{ x: 9, y: mid.y - 1, z: 6.2 },
					50,
					46,
				),
				across(
					{ x: 30, y: COURT_H + 14, z: 9 },
					{ x: 25, y: COURT_H + 13, z: 8.6 },
					{ x: 9, y: mid.y - 2, z: 5 },
					52,
					48,
				),
			],
		},
		{
			ms: 12_000,
			cam: [
				across(
					{ x: COURT_W + 9, y: COURT_H - 2, z: 13 },
					{ x: COURT_W + 9, y: COURT_H - 12, z: 13 },
					{ x: COURT_W - 22, y: mid.y - 5, z: 5 },
					52,
					52,
				),
				across(
					{ x: COURT_W + 9, y: 2, z: 13 },
					{ x: COURT_W + 9, y: 12, z: 13 },
					{ x: COURT_W - 22, y: mid.y + 5, z: 5 },
					52,
					52,
				),
				across(
					{ x: COURT_W + 13, y: COURT_H + 2, z: 17 },
					{ x: COURT_W + 13, y: COURT_H - 8, z: 17 },
					{ x: COURT_W - 20, y: mid.y - 4, z: 4 },
					56,
					56,
				),
			],
		},
		{
			ms: 10_000,
			cam: (
				[
					[3.5, 1, 12, 1],
					[-3.5, -1, 12, 1],
					[2.4, 0.8, 8.5, 0.75],
					[-2.4, -0.8, 8.5, 0.75],
				] as const
			).map(([x0, x1, back, k]) =>
				across(
					{ x: coachAt.x + x0, y: coachAt.y + back, z: 5.6 },
					{ x: coachAt.x + x1, y: coachAt.y + back + 0.5, z: 5.5 },
					{ x: coachAt.x, y: coachAt.y, z: 4.4 },
					12 * k,
					10.5 * k,
				),
			),
		},
		{
			ms: 14_000,
			cam: across(
				{ x: mid.x - 12, y: COURT_H + 44, z: 30 },
				{ x: mid.x + 12, y: COURT_H + 44, z: 30 },
				{ x: mid.x, y: mid.y - 4, z: 5 },
				112,
				112,
			),
		},
	];
	// (Where everybody is at a time: of a usual build till he has been drawn.)
	const anyBody = bodyOf(78, 215);
	const worth = worthOf(cast);
	const buildOf = (pid: number) =>
		castBody.get(pid) ?? bodies?.(pid) ?? anyBody;
	const cameraAt = filmed(
		takes,
		WARMUP_MS,
		(t) =>
			[
				...warmupAt(warm, t % WARMUP_MS, buildOf).players,
				castState(-11, coachBeats, t % DAY_LOOP, () => 0),
			].map((p) => seenOf(p, buildOf(p.pid), worth(p.pid))),
		// (The arena's stands are nowhere near them.)
		{
			pos: new Int16Array(),
			index: new Uint16Array(),
			unit: 1,
			boxes: BASKETS,
		},
	);

	const tl = { ...warm.tl, end: DAY_MS };
	return {
		show: { tl, parts: warm.parts },
		ms: DAY_MS,
		moment: (time, bodyFor) => {
			bodies = bodyFor;
			const { players: all, balls } = drillsAt(time, bodyFor);
			return {
				t: time,
				players: all.filter((p) => p.pid >= 0),
				ball: balls[0] ?? { x: mid.x, y: mid.y, z: BALL_R },
				balls: [...balls.slice(1), ...loose],
			};
		},
		aim: (time, narrow) => shotOf(cameraAt(time, narrow)),
		// (Nobody working a game is there for it.)
		crew: () => false,
		cast,
		castAt: (time) => [
			withBody(
				castState(-11, coachBeats, time % DAY_LOOP, () => 0),
				castBody.get(-11)!,
			),
			...(bodies
				? drillsAt(time, bodies).players.filter((p) => p.pid < 0)
				: []),
		],
		seated: fit.map((p) => p.pid),
	};
};

// WHAT THEY PRACTICE IN: the team's reversible practice jersey - its dark
// side out on some of them, its white on the rest - over a T-shirt on most
// of them, the team's own name and his number on it (the same one wherever
// they practice), no name on his back, and the team's practice
// shorts: made as his uniform is, hanging on him (see meshBody.ts wearOf).
// Or, some of them, the team's long-sleeved shooting shirt over it, or
// tights under his shorts.
export const practiceDress = (
	pid: number,
	seed: string,
	team: ShootTeam,
	look: Look,
): Look => {
	const rng = makeCourtRng(`practice|dress|${seed}|${pid}`);
	const white = rng() < 0.5;
	const [road] = kitsFor(team, team);
	const darkest = byDark(team.colors)[0]!;
	// (Its color: the road jersey's, if that is one - black for a team in
	// white and gray.)
	const color =
		lightness(road.jersey) < 0.6
			? road.jersey
			: lightness(darkest) < 0.5
				? darkest
				: "#1e2026";
	const jersey = white ? "#f1f1ee" : color;
	const number = white ? color : "#f1f1ee";
	const under = ["#8e9197", "#1e2026", "#f1f1ee", "#5d6168"][
		Math.floor(rng() * 4)
	]!;
	const shirt = rng() < 0.22;
	const tights = rng() < 0.25;
	const tee = rng() < 0.75;
	const shorts = lightness(color) < 0.5 ? color : "#1e2026";
	const next: Look = {
		...look,
		kit: {
			...look.kit,
			jersey,
			trim: jersey,
			number,
			numberEdge: number,
			chest: number,
			shorts,
			stripe: shorts,
		},
		...(shirt
			? {
					outfit: {
						sleeves: "long",
						plain: true,
						over: { top: "shooter", topStyle: "printed" },
					},
				}
			: {}),
		lastName: "",
		wordmark: team.name ?? team.region ?? team.abbrev ?? "",
	};
	delete next.kitArt;
	delete next.crest;
	if (next.gear) {
		const { tee: _tee, tights: _tights, ...own } = next.gear;
		next.gear = {
			...own,
			...(tee && !shirt ? { tee: under } : {}),
			...(tights ? { tights: { legs: "RL", color: "#17181b" } } : {}),
		};
	}
	return next;
};
