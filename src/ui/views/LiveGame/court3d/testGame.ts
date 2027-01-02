import { makeCourtRng } from "../courtRng.ts";
import {
	compileCourt,
	compileCourtPart,
	type Act,
	type CourtInput,
	type CourtPlayer,
	type RawEvent,
} from "./director.ts";
import { netsForTests } from "./learned/forTests.ts";
import { netsNow, setNets } from "./learned/load.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";

// FOR THE TESTS: when in an act its move is that far along (see Act.clock:
// each dunk has its own) - past its end, on at the act's own length.
export const whenOf = (a: Act, phase: number): number => {
	const k = a.clock ?? [
		[0, 0],
		[1, 1],
	];
	const i = Math.max(
		1,
		k.findIndex(([, p]) => p >= Math.min(phase, 1)),
	);
	const [u0, p0] = k[i - 1]!;
	const [u1, p1] = k[i]!;
	const u =
		phase > 1 ? phase : u0 + ((u1 - u0) * (phase - p0)) / (p1 - p0 || 1);
	return a.t0 + u * (a.t1 - a.t0);
};

// (The ball dead after it, and no shot or board to come.)
const isDead = (e: RawEvent) =>
	["ft", "outOfBounds", "period", "pfNonShooting", "timeout", "tov"].includes(
		e.type,
	) ||
	(e.type === "stl" && e.outOfBounds);

// FOR THE TESTS: a small stand-in for GameSim.basketball's play-by-play,
// made up from a seed. The same event shapes, in the same orders the sim
// emits them (an attempt, then a make, a miss and a rebound, a block, or a
// shooting foul and its free throws; a putback with no attempt line;
// turnovers, steals, fouls, subs, timeouts and period breaks). Raw team 0 is
// home, as in the sim.
//
// (`late`: from the 4th on, a period's last `late` seconds only, played
// down to the horn - the finishes of games, last minutes and all. Without
// it, 22 trips a period and then the horn, wherever the clock is.)
// (`men`: how many each team has - 8, or a long roster.)
export const fakeGame = (
	seed: string,
	possessions: number,
	late?: number,
	men = 8,
	// (Nobody subbed in with the ball live, as the sim never does: see playedGame.)
	deadSubs = false,
) => {
	const rng = makeCourtRng(seed);
	const pick = <T>(arr: T[]): T => arr[Math.floor(rng() * arr.length)]!;
	const POS = ["PG", "SG", "SF", "PF", "C", "G", "F", "C"];
	const SKILLS = [["B", "Ps"], ["3"], [], ["R"], ["Di", "R"], ["B"], [], ["R"]];
	const two = men > 9 ? 101 : 11;
	const roster: [number[], number[]] = [
		Array.from({ length: men }, (_, j) => 1 + j),
		Array.from({ length: men }, (_, j) => two + j),
	];
	const players: CourtPlayer[] = [];
	for (const raw of [0, 1] as const) {
		roster[raw].forEach((pid, j) => {
			players.push({
				pid,
				team: raw === 0 ? 1 : 0,
				pos: POS[j % POS.length],
				skills: SKILLS[j % SKILLS.length],
			});
		});
	}
	const onCourt: [number[], number[]] = [
		roster[0].slice(0, 5),
		roster[1].slice(0, 5),
	];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (const pid of onCourt[raw]) {
			events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
		}
	}
	let clock = 720;
	let period = 1;
	const tick = (lo: number, hi: number) => {
		clock = Math.max(0.5, clock - (lo + rng() * (hi - lo)));
		return Math.round(clock * 10) / 10;
	};
	events.push({
		type: "jumpBall",
		t: 0,
		pid: onCourt[0][4],
		pid2: onCourt[1][4],
		clock,
	});
	let o: 0 | 1 = 0;
	let putbackFor: number | undefined;

	const rebound = (shooterTeam: 0 | 1) => {
		const r = rng();
		if (r < 0.08) {
			// Out off the team that touched it last (as in the sim, mostly the
			// shooting team), and the other team's ball.
			const t = (rng() < 0.9 ? shooterTeam : 1 - shooterTeam) as 0 | 1;
			events.push({
				type: "outOfBounds",
				t,
				on: t === shooterTeam ? "offense" : "defense",
				clock: tick(0.2, 1),
			});
			o = (1 - t) as 0 | 1;
			return;
		}
		if (r < 0.75) {
			const d = (1 - shooterTeam) as 0 | 1;
			events.push({
				type: "drb",
				t: d,
				pid: pick(onCourt[d]),
				clock: tick(0.2, 1),
			});
			o = d;
		} else {
			const pid = pick(onCourt[shooterTeam]);
			events.push({ type: "orb", t: shooterTeam, pid, clock: tick(0.2, 1) });
			o = shooterTeam;
			if (rng() < 0.5) {
				putbackFor = pid;
			}
		}
	};
	const freeThrows = (team: 0 | 1, pid: number, n: number) => {
		for (let k = 0; k < n; k++) {
			const made = rng() < 0.75;
			events.push({ type: made ? "ft" : "missFt", t: team, pid, clock });
			if (made) {
				events.push({ type: "stat", t: team, pid, s: "pts", amt: 1 });
			}
			if (k === n - 1) {
				if (made) {
					o = (1 - team) as 0 | 1;
				} else {
					rebound(team);
				}
			}
		}
	};

	let sub:
		| { type: "sub"; t: 0 | 1; pids: number[]; pidsOff: number[] }
		| undefined;
	let trips = 0;
	for (let n = 0; n < possessions; n++) {
		const d = (1 - o) as 0 | 1;
		if (
			n > 0 &&
			(late !== undefined && period >= 4 ? clock < 6 : trips === 22)
		) {
			events.push({ type: "endOfPeriod", t: o, reason: "noShot", clock: 0 });
			period += 1;
			clock = 720;
			events.push({ type: "period", period, clock });
			const off = onCourt[0].slice(0, 2);
			const on = roster[0].filter((p) => !onCourt[0].includes(p)).slice(0, 2);
			onCourt[0] = [...onCourt[0].filter((p) => !off.includes(p)), ...on];
			events.push({ type: "sub", t: 0, pids: on, pidsOff: off, clock });
			if (late !== undefined && period >= 4) {
				clock = late;
			}
			trips = 0;
		}
		trips += 1;
		if (rng() < 0.05) {
			events.push({
				type: "timeout",
				t: o,
				numLeft: 3,
				advancesBall: false,
				clock: tick(0, 0),
			});
		}
		if (rng() < 0.06) {
			const team = (rng() < 0.5 ? 0 : 1) as 0 | 1;
			const off = [pick(onCourt[team])];
			const on = [pick(roster[team].filter((p) => !onCourt[team].includes(p)))];
			sub ??= { type: "sub", t: team, pids: on, pidsOff: off };
		}
		if (
			sub &&
			(!deadSubs || isDead(events.findLast((e) => e.type !== "stat")!))
		) {
			const { t: team, pids: on, pidsOff: off } = sub;
			// (Unless a new period has swapped one of them already.)
			const five = onCourt[team];
			if (five.includes(off[0]!) && !five.includes(on[0]!)) {
				onCourt[team] = [...five.filter((p) => !off.includes(p)), ...on];
				events.push({ ...sub, clock });
			}
			sub = undefined;
		}

		if (putbackFor !== undefined && onCourt[o].includes(putbackFor)) {
			const pid = putbackFor;
			putbackFor = undefined;
			if (rng() < 0.55) {
				events.push(
					{
						type: "fgPutBack",
						t: o,
						pid,
						clock: tick(0.3, 1.2),
						period,
					},
					{ type: "stat", t: o, pid, s: "pts", amt: 2 },
				);
				o = d;
			} else {
				events.push({ type: "missPutBack", t: o, pid, clock: tick(0.3, 1.2) });
				rebound(o);
			}
			continue;
		}
		putbackFor = undefined;

		const r = rng();
		const shooter = pick(onCourt[o]);
		if (r < 0.7) {
			const zone = pick(["AtRim", "LowPost", "MidRange", "Tp"]);
			events.push({
				type: zone === "Tp" ? "fgaTp" : `fga${zone}`,
				t: o,
				pid: shooter,
				clock: tick(4, 18),
				desperation: false,
			});
			const res = rng();
			if (res < 0.45) {
				const ast =
					rng() < 0.6
						? pick(onCourt[o].filter((p) => p !== shooter))
						: undefined;
				const andOne = rng() < 0.05;
				const base = zone === "Tp" ? "tp" : `fg${zone}`;
				events.push(
					{
						type: andOne ? `${base}AndOne` : base,
						t: o,
						pid: shooter,
						pidAst: ast,
						pidDefense: zone === "AtRim" ? pick(onCourt[d]) : undefined,
						pidFoul: andOne ? pick(onCourt[d]) : undefined,
						clock: tick(0.2, 1.5),
						period,
					},
					{
						type: "stat",
						t: o,
						pid: shooter,
						s: "pts",
						amt: zone === "Tp" ? 3 : 2,
					},
				);
				if (andOne) {
					freeThrows(o, shooter, 1);
				} else {
					o = d;
				}
			} else if (res < 0.88) {
				events.push({
					type: zone === "Tp" ? "missTp" : `miss${zone}`,
					t: o,
					pid: shooter,
					clock: tick(0.2, 1.5),
				});
				rebound(o);
			} else if (res < 0.95) {
				events.push({
					type: zone === "Tp" ? "blkTp" : `blk${zone}`,
					t: d,
					pid: pick(onCourt[d]),
					clock: tick(0.1, 0.4),
				});
				rebound(o);
			} else {
				events.push({
					type: zone === "Tp" ? "pfTP" : "pfFG",
					t: d,
					pid: pick(onCourt[d]),
					pidShooting: shooter,
					clock,
				});
				freeThrows(o, shooter, zone === "Tp" ? 3 : 2);
			}
		} else if (r < 0.8) {
			events.push({
				type: "tov",
				t: o,
				pid: shooter,
				outOfBounds: rng() < 0.3,
				clock: tick(3, 12),
			});
			o = d;
		} else if (r < 0.88) {
			events.push({
				type: "stl",
				t: d,
				pid: pick(onCourt[d]),
				pidTov: shooter,
				outOfBounds: rng() < 0.1,
				clock: tick(3, 12),
			});
			o = d;
		} else if (r < 0.9) {
			// Knocked out of bounds by the defense: still their ball.
			events.push({
				type: "outOfBounds",
				t: d,
				on: "defense",
				clock: tick(0, 10),
			});
		} else if (r < 0.95) {
			events.push({
				type: "pfNonShooting",
				t: d,
				pid: pick(onCourt[d]),
				clock: tick(2, 10),
			});
		} else {
			events.push({
				type: "pfBonus",
				t: d,
				pid: pick(onCourt[d]),
				pidShooting: shooter,
				clock: tick(2, 10),
			});
			freeThrows(o, shooter, 2);
		}
	}
	events.push(
		{ type: "endOfPeriod", t: o, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	return { events, players };
};

export const gidOf = (seed: string) =>
	[...seed].reduce((h, c) => (h * 31 + c.charCodeAt(0)) % 100_000, 7);

// A game a part at a time, as every device stages it, each part put on the end
// of the ones before (see parts.ts).
export const inParts = (
	input: CourtInput,
	stage: typeof compileCourtPart = compileCourtPart,
): Staged => {
	const parts = partsOf(input.events);
	return parts
		.map((part, k) => stage(input, part, k === parts.length - 1))
		.reduce((a, b) => mergeCourt(a, b));
};

// (For staging as devices do: a man in for another with the play going on, as
// fakeGame has it now and then, is thrown his passes where he comes on.)
export const playedGame = (
	seed: string,
	possessions: number,
	late?: number,
	men?: number,
) => fakeGame(seed, possessions, late, men, true);

// STAGED AS DEVICES STAGE IT: in parts, the ten moved a step at a time by their
// own bodies, and the plays the learned ones (see learned/load.ts). Every test
// stages its games with these. Staged any other way, as no device does it, a
// move can be seen ten times as often, or never - and passes go through the rim.
// (A test in a browser only wants the lines of a game: see courtLooks.)
const PLAYS = "process" in globalThis ? await netsForTests() : undefined;
const AS_PLAYED = { step: true, possession: true, learned: true };
export const playedPart: typeof compileCourtPart = (input, part, last) => {
	const was = netsNow();
	setNets(was ?? PLAYS);
	try {
		return compileCourtPart({ ...AS_PLAYED, ...input }, part, last);
	} finally {
		setNets(was);
	}
};
// (Each team at the one end all game, so that a test can ask anything of it
// without first saying which half it is - see geometry.ts withEndsAt.)
export const playedCourt = (input: CourtInput): Staged =>
	inParts({ oneEnd: true, ...input }, playedPart);

export const compile = (seed: string, possessions = 120, late?: number) => {
	const { events, players } = playedGame(seed, possessions, late);
	const tl = playedCourt({ events, players, gid: gidOf(seed) });
	return { events, players, tl };
};

// (Stepped, unless COURT3D_STEP=0.)
export const stepped =
	(globalThis as { process?: { env?: Record<string, string | undefined> } })
		.process?.env?.COURT3D_STEP !== "0";

// The director's own plans and the clips' own feet, none of the learned plays over
// them: for the tests of just that, of hundreds of moves of a kind (as devices stage
// it, the learned plays have most of those moves their own way, and a whole game
// takes several times as long).
export const compileStepped = (
	seed: string,
	possessions = 120,
	late?: number,
) => {
	const { events, players } = fakeGame(seed, possessions, late);
	const tl = compileCourt({ events, players, gid: gidOf(seed), step: stepped });
	return { events, players, tl };
};

// (As the director lays it down, nothing of it played out: for what he decides
// himself, read off his own runs.)
export const compileLaid = (seed: string, possessions = 120) => {
	const { events, players } = fakeGame(seed, possessions);
	const tl = compileCourt({ events, players, gid: gidOf(seed) });
	return { events, players, tl };
};
