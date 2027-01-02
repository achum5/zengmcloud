import { assert, describe, test } from "vitest";
import {
	realTrophyShapeOf,
	realTrophyShapesSchema,
} from "../../../../common/realTrophyShapes.ts";
import { stakesOf } from "./courtInput.ts";
import {
	compileCourt,
	type CourtPlayer,
	type RawEvent,
	type Stakes,
} from "./director.ts";
import { COMMISSIONER } from "./draftStage.ts";
import { DAPS, holdOn } from "./embrace.ts";
import { bodyPoint, poseOf, whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W } from "./geometry.ts";
import { ANIMS, bodyOf, skeleton } from "./poses.ts";
import { netsForTests } from "./learned/forTests.ts";
import { setNets } from "./learned/load.ts";
import { momentAt } from "./scene.ts";
import { inParts } from "./testGame.ts";
import {
	STAGE,
	TITLE_SPOTS,
	titleAnims,
	titleCam,
	titleCast,
	titleFocus,
	titleOn,
	trophyWith,
} from "./titleStage.ts";
import { TITLE_AT } from "./titleTimes.ts";
import { handsOnTrophy } from "./trophyHands.ts";
import { trophyPlace } from "./trophyHold.ts";
import { PLAIN_PLAQUE, PLAIN_TROPHY } from "./trophyShape.ts";

// The last seconds of a game, side `side` winning it (1 the home team).
// (`played`: staged as every device has it - in parts, by the learned plays.)
const won = (
	stakes: Stakes | undefined,
	side: 0 | 1,
	gid = 3,
	played = false,
) => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	const by = side === 1 ? 0 : 1;
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 13; j++) {
			const pid = raw * 100 + j + 1;
			players.push({
				pid,
				team: raw === 0 ? 1 : 0,
				pos: ["PG", "SG", "SF", "PF", "C"][j % 5],
			});
			events.push({ type: "stat", t: raw, pid, s: "pts", amt: 0 });
			if (j < 5) {
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
	}
	const pid = by * 100 + 2;
	events.push(
		{ type: "quarter", quarter: 4, clock: 12 },
		{ type: "fgaTp", t: by, pid, clock: 9, desperation: false },
		{ type: "tp", t: by, pid, clock: 8 },
		{ type: "stat", t: by, pid, s: "pts", amt: 3 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	const tl = played
		? inParts({
				events,
				players,
				gid,
				stakes,
				step: true,
				possession: true,
				learned: true,
			})
		: compileCourt({ events, players, gid, stakes });
	return { tl, horn: tl.beats.at(-1)!.actionStart };
};
const TITLE: Stakes = {
	won: [3, 3],
	toWin: 4,
	finals: true,
	onFloor: true,
};

describe("a title won", () => {
	test("the whole bench is out there with them within seconds", () => {
		for (const side of [0, 1] as const) {
			const { tl, horn } = won(TITLE, side);
			const stage = tl.title!;
			assert.strictEqual(stage.side, side);
			assert.isAtLeast(stage.men.length, 12);
			const out = stage.men.filter((pid) => {
				const P = whereIs(tl, pid, horn + 4500);
				return P.y > 4 && P.y < COURT_H && P.x > 4 && P.x < COURT_W - 4;
			});
			assert.isAtLeast(out.length, stage.men.length - 1);
			assert.isAbove(stage.t0, horn + 9000);
			assert.isBelow(stage.t0, horn + 24_000);
			// (Confetti only in his own building.)
			assert.strictEqual(
				tl.fx.some((f) => f.kind === "confetti"),
				side === 1,
			);
		}
	}, 60_000);

	test("the best of them in another's arms, the rest arm in arm round them", () => {
		const { tl, horn } = won(TITLE, 1);
		const s = tl.title!;
		const players = [0, 1].flatMap((t) =>
			Array.from({ length: 13 }, (_, j) => ({
				pid: t * 100 + j + 1,
				team: t === 0 ? (1 as const) : (0 as const),
			})),
		);
		const body = bodyOf();
		const m = momentAt(tl, horn + 4900, players, () => body);
		const all = holdOn(m.players, () => body);
		const star = all.find((p) => p.pid === s.star)!;
		assert.strictEqual(star.anim, "embraceMan");
		assert.isDefined(star.hold?.R);
		assert.isDefined(star.hold?.L);
		const linked = all.filter((p) => p.anim === "linkLeap");
		assert.isAtLeast(linked.length, 6);
		for (const p of linked) {
			assert.isTrue(!!p.hold?.R || !!p.hold?.L, `${p.pid}`);
		}
	}, 60_000);

	test("wherever the last play left them, the two of them are there for it", async () => {
		setNets(await netsForTests());
		try {
			for (const [side, gid] of [
				[0, 5],
				[0, 8],
				[1, 2],
			] as const) {
				const { tl, horn } = won(TITLE, side, gid, true);
				const { star } = tl.title!;
				const hug = (pid: number) =>
					tl.tracks
						.get(pid)!
						.acts.find((a) => a.anim === "embraceMan" && a.t0 > horn)!;
				const his = hug(star);
				const mate = tl.title!.men.find(
					(pid) => pid !== star && hug(pid)?.t0 === his.t0,
				)!;
				for (const u of [0.25, 0.5, 0.75]) {
					const t = his.t0 + (his.t1 - his.t0) * u;
					const P = whereIs(tl, star, t);
					const Q = whereIs(tl, mate, t);
					assert.isBelow(
						Math.hypot(P.x - Q.x, P.y - Q.y),
						2.8,
						`${side} ${gid} at ${u}`,
					);
				}
			}
		} finally {
			setNets(undefined);
		}
	}, 120_000);

	test("after any other game, two men who greet each other stand in front of each other", async () => {
		setNets(await netsForTests());
		try {
			let greetings = 0;
			const missed: string[] = [];
			for (const gid of [6, 7]) {
				const { tl, horn } = won(undefined, 0, gid, true);
				const all = [...tl.tracks.values()].flatMap((tr) =>
					tr.acts
						.filter((a) => a.t0 > horn && DAPS.has(a.anim))
						.map((a) => ({ pid: tr.pid, a })),
				);
				for (const [i, { pid, a }] of all.entries()) {
					const o = all
						.slice(i + 1)
						.find((x) => x.a.t0 === a.t0 && x.a.t1 === a.t1);
					if (!o) {
						continue;
					}
					greetings += 1;
					const t = a.t0 + (a.t1 - a.t0) * 0.3;
					const P = whereIs(tl, pid, t);
					const Q = whereIs(tl, o.pid, t);
					const d = Math.hypot(P.x - Q.x, P.y - Q.y);
					if (d > 3.2) {
						missed.push(`${gid}: ${pid} ${o.pid} ${d.toFixed(1)} ft`);
					}
				}
			}
			assert.isAbove(greetings, 30);
			assert.deepStrictEqual(missed, []);
		} finally {
			setNets(undefined);
		}
	}, 120_000);

	test("hands on it as he holds it up, more than his own", () => {
		const { tl } = won(TITLE, 1);
		const s = tl.title!;
		const body = bodyOf();
		for (const u of [TITLE_AT.coachLift + 2500, TITLE_AT.starLift + 2000]) {
			const { men, crew } = titleCast(s, s.t0 + u, []);
			const all = handsOnTrophy(
				[...men, ...crew],
				s,
				s.t0 + u,
				0.42,
				() => body,
			);
			const at = trophyPlace(s, s.t0 + u, 0.42, (pid) => {
				const st = all.find((x) => x.pid === pid);
				return st && { st, sk: skeleton(body, poseOf(st)) };
			});
			const near = all.filter((st) => {
				if (st.anim !== "reachIn") {
					return false;
				}
				const sk = skeleton(body, poseOf(st));
				const arm = st.mirror ? sk.armL : sk.armR;
				const p = bodyPoint(st, arm.tip ?? arm.end);
				return (
					Math.hypot(p.x - at.o[0], p.y - at.o[1]) < 1.3 && p.z > at.o[2] - 1.1
				);
			});
			assert.isAtLeast(near.length, 2, `${u}`);
		}
	}, 60_000);

	test("in focus as it is handed over: the two of them, nobody turning sharp or soft meanwhile", () => {
		for (const side of [0, 1] as const) {
			const s = won(TITLE, side).tl.title!;
			const focusAt = (u: number) => {
				const { men, crew } = titleCast(s, s.t0 + u, []);
				return titleFocus(s, titleCam(s, s.t0 + u, true).deep, [
					...men,
					...crew,
				]);
			};
			let was: string | undefined;
			for (let u = TITLE_AT.pass - 200; u < TITLE_AT.starLift - 300; u += 50) {
				const on = focusAt(u)!;
				assert.include(on, s.star);
				assert.include(on, -11 - s.side);
				const now = on.toSorted((a, b) => a - b).join();
				assert.strictEqual(now, was ?? now, `${side} ${u}`);
				was = now;
			}
			// (All of them on the lift; the whole building in focus out wide.)
			assert.isAtLeast(
				focusAt(TITLE_AT.starLift + 2000)!.length,
				s.men.length + 1,
			);
			assert.isUndefined(focusAt(2000));
		}
	}, 60_000);

	test("no stage for a series, a title before they were given on the floor, or a title still to win", () => {
		for (const stakes of [
			undefined,
			{ ...TITLE, finals: false, onFloor: undefined },
			{ won: [3, 3], toWin: 4, finals: true },
			{ ...TITLE, won: [2, 2] },
		] as (Stakes | undefined)[]) {
			assert.isUndefined(won(stakes, 1).tl.title);
		}
	}, 60_000);

	test("the trophy goes from the stand to the commissioner, the coach and the best of them", () => {
		const { tl } = won(TITLE, 1);
		const s = tl.title!;
		const seen: string[] = [];
		for (let u = 0; u < TITLE_AT.end; u += 50) {
			const h = trophyWith(s, s.t0 + u);
			const say = "to" in h ? `${h.by}>${h.to}` : `${h.by}`;
			if (seen.at(-1) !== say) {
				seen.push(say);
			}
		}
		const coach = -11 - s.side;
		assert.deepStrictEqual(seen, [
			"stand",
			`${COMMISSIONER}`,
			`${COMMISSIONER}>${coach}`,
			`${coach}`,
			`${coach}>${s.star}`,
			`${s.star}`,
		]);
		assert.include(s.men, s.star);
	}, 60_000);

	test("everybody has his own place on the stage, doing something there is", () => {
		for (const side of [0, 1] as const) {
			const s = won(TITLE, side).tl.title!;
			for (const anim of titleAnims(s)) {
				assert.property(ANIMS, anim);
			}
			for (const u of [500, 5000, 12_000, 20_000, TITLE_AT.end + 9000]) {
				const { men } = titleCast(s, s.t0 + u, []);
				for (const [i, a] of men.entries()) {
					assert.isTrue(
						a.x > STAGE.x0 &&
							a.x < STAGE.x1 &&
							a.y > STAGE.y0 &&
							a.y < STAGE.y1,
						`${a.pid} at ${u}`,
					);
					for (const b of men.slice(i + 1)) {
						assert.isAbove(
							Math.hypot(a.x - b.x, a.y - b.y),
							1.1,
							`${a.pid} ${b.pid} at ${u}`,
						);
					}
				}
			}
		}
	}, 60_000);

	test("nobody taking pictures is in the way of the lift", () => {
		const s = won(TITLE, 1).tl.title!;
		const { crew } = titleCast(
			s,
			s.t0 + TITLE_AT.starLift + 1000,
			[-201, -202, -203, -204, -205, -206, -207, -208, -209],
		);
		const down = crew.filter((c) => c.anim === "kneelShoot");
		assert.lengthOf(down, 9);
		for (const c of down) {
			assert.isAbove(Math.abs(c.x - TITLE_SPOTS.STAR.x), 1.5, `${c.pid}`);
			assert.isAbove(Math.abs(c.x - TITLE_SPOTS.COACH.x), 1.5, `${c.pid}`);
		}
	}, 60_000);

	test("a school's title game: one game for all of it, the wall behind them", () => {
		const stakes = stakesOf({
			playoffs: true,
			nationalTitle: true,
			season: 2030,
		});
		assert.deepStrictEqual(stakes, {
			won: [0, 0],
			toWin: 1,
			finals: true,
			onFloor: true,
		});
		for (const side of [0, 1] as const) {
			const { tl } = won(stakes, side, 203_090_001);
			assert.isTrue(tl.title?.college);
			assert.isDefined(tl.line);
			assert.isTrue(tl.fx.some((f) => f.kind === "confetti"));
			assert.isDefined(titleOn(tl, tl.title!.t0));
		}
		assert.isUndefined(
			stakesOf({ playoffs: true, nationalTitle: true, season: 1980 })!.onFloor,
		);
	}, 60_000);
});

describe("trophyShapes in Real Team Info", () => {
	const shapes = realTrophyShapesSchema.parse({
		1978: PLAIN_TROPHY,
		2022: {
			parts: [
				...PLAIN_PLAQUE.parts,
				{
					kind: "cord",
					of: "gold",
					line: [
						[0.2, 0.2],
						[0.3, 1.2],
					],
					path: [
						[-40, 0.4],
						[40, 0.9],
					],
				},
			],
		},
	});
	test("a season's is the last one listed by then", () => {
		assert.isUndefined(realTrophyShapeOf(shapes, 1977));
		assert.strictEqual(realTrophyShapeOf(shapes, 2021), shapes["1978"]);
		assert.strictEqual(realTrophyShapeOf(shapes, 2050), shapes["2022"]);
		assert.isUndefined(realTrophyShapeOf(undefined, 2050));
	});
	test("a part missing what it is made by is no part", () => {
		for (const part of [
			{ kind: "ball", of: "gold" },
			{ kind: "round", of: "gold" },
			{
				kind: "cord",
				of: "gold",
				line: [
					[0.2, 0],
					[0.2, 1],
				],
			},
			{
				kind: "round",
				of: "jade",
				line: [
					[0.2, 0],
					[0.2, 1],
				],
			},
		]) {
			assert.isFalse(
				realTrophyShapesSchema.safeParse({ 1978: { parts: [part] } }).success,
			);
		}
	});
});
