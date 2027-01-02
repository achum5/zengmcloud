// record.mjs GAME.json PART OUT : a part of a game staged the way every device
// stages it, and every man on the floor and the ball written down 60 times a
// second exactly as the picture has them (momentAt, asked the way the court's
// own frames ask it, learned movement and all) - for bugs.py.
// Nothing in the game reads it.
//
// The game is watched whole (the ball brought up at real speed): only the dead
// ball is run through fast, and that is left out. OUT.f32: the frames, then the
// men, a row a man a frame (see HEAD, MAN). OUT.json: what they hold, the
// staged lines, the ball's pieces, each man's acts, the whistles, screens, and
// what the referee would call (referee.ts). OUT.off: everybody off the floor
// (the benches, the coaches, the officials, those working the game), 20 times
// a second, a row a man (see OFF).
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { gunzipSync } from "node:zlib";
import { COLLEGE_GID_MIN } from "../../src/common/collegeGid.ts";
import { pickShotSpots, withShotsAt } from "../../src/common/shotSpots.ts";
import {
	CAM_HOLD,
	operate,
	type Operator,
	project,
} from "../../src/ui/views/LiveGame/court3d/camera.ts";
import {
	FOLLOW_RATES,
	SPOT_STANDS,
	standCamera,
} from "../../src/ui/views/LiveGame/court3d/cameraView.ts";
import {
	buildClocks,
	gameClockAt,
	shotClockAt,
} from "../../src/ui/views/LiveGame/court3d/clock.ts";
import { compileStaged } from "../../src/ui/views/LiveGame/court3d/director.ts";
import {
	arenaShotAt,
	bodyPoint,
	frontAhead,
	frontsFor,
	holdOf,
	lastCut,
	poseOf,
	selvesAhead,
	shownAt,
	stageStarts,
} from "../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { crewAt, crewBody } from "../../src/ui/views/LiveGame/court3d/crew.ts";
import { crewFor } from "../../src/ui/views/LiveGame/court3d/crewWho.ts";
import {
	rimX,
	withEndsAt,
} from "../../src/ui/views/LiveGame/court3d/geometry.ts";
import { bonesDrawn } from "../../src/ui/views/LiveGame/court3d/handsOff.ts";
import { netsForTests } from "../../src/ui/views/LiveGame/court3d/learned/forTests.ts";
import { setNets } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import {
	setFinishes,
	unpackFinishes,
} from "../../src/ui/views/LiveGame/court3d/moves/finish.ts";
import { setNet } from "../../src/ui/views/LiveGame/court3d/mover/men.ts";
import { readNet } from "../../src/ui/views/LiveGame/court3d/mover/net.ts";
import { officialsAt } from "../../src/ui/views/LiveGame/court3d/officials.ts";
import { partsOf } from "../../src/ui/views/LiveGame/court3d/parts.ts";
import {
	fastAt,
	fastAtIn,
	showWhole,
} from "../../src/ui/views/LiveGame/court3d/pictureSpeed.ts";
import {
	bodyOf,
	MESH_BUILD,
} from "../../src/ui/views/LiveGame/court3d/poses.ts";
import { refereed } from "../../src/ui/views/LiveGame/court3d/referee.ts";
import {
	benchStates,
	momentAt,
} from "../../src/ui/views/LiveGame/court3d/scene.ts";
import { withSpots } from "../../src/ui/views/LiveGame/court3d/shotSpots.ts";
import {
	type TvOver,
	tvPlayAt,
	tvShot,
} from "../../src/ui/views/LiveGame/court3d/tvCamera.ts";

const HEAD = [
	"t",
	// (Goes up by one wherever the picture cuts, or something is left out.)
	"run",
	// (How fast it is shown by default: over 1, the set got going.)
	"fast",
	"clock",
	"shotClock",
	"bx",
	"by",
	"bz",
	"holder",
	"piece",
	// (The rim team 0 goes at.)
	"rim0",
	// (Where the ball is in the picture, the broadcast's camera on a computer's
	// screen: shares of it, across and down. And how wide that shot is, feet.)
	"u",
	"v",
	"wide",
	// (The same on a phone.)
	"phoneU",
	"phoneV",
	// (The three officials.)
	"r0x",
	"r0y",
	"r1x",
	"r1y",
	"r2x",
	"r2y",
] as const;
const MAN = [
	"frame",
	"pid",
	"team",
	"anim",
	"learned",
	"x",
	"y",
	"z",
	"yaw",
	"holding",
	"downR",
	"downL",
	// (Where his hips are in the picture, and how much of its height he is.)
	"u",
	"v",
	"tall",
	"phoneU",
	"phoneV",
	// (How far learned movement has him off where the game sends him.)
	"offX",
	"offY",
] as const;
const JOINTS = [
	"pelvis",
	"chest",
	"head",
	"shoulderL",
	"shoulderR",
	"elbowL",
	"elbowR",
	"wristL",
	"wristR",
	"handL",
	"handR",
	"hipL",
	"hipR",
	"kneeL",
	"kneeR",
	"ankleL",
	"ankleR",
	"toeL",
	"toeR",
] as const;
const OFF = [
	"frame",
	"pid",
	// (OFF_KINDS)
	"kind",
	"team",
	"anim",
	"x",
	"y",
	"z",
	"yaw",
] as const;
const OFF_KINDS = ["bench", "ref", "coach", "photo", "other"];
const OFF_JOINTS = [
	"pelvis",
	"chest",
	"head",
	"handL",
	"handR",
	"kneeL",
	"kneeR",
	"toeL",
	"toeR",
] as const;
const OFF_EVERY = 3;
// (Those who hardly leave their spots, once a second.)
const STILL = ["photo", "table", "staff"];
const STILL_EVERY = 60;
const FRAME = 1000 / 60;
// (The court asks for what comes next this often, ms - see courtFrames.ts.)
const AHEAD = 80;

const unzipped = (file: string) => {
	const b = readFileSync(file);
	return new Uint8Array(b[0] === 0x1f ? gunzipSync(b) : b);
};

const [game, partNo, out] = process.argv.slice(2);
const env = process.env;
const name = game!
	.split("/")
	.at(-1)!
	.replace(/\.json$/, "");
// (Seeds from 9000 on are college games: see simGames.test.ts.)
const seed = Number(/(\d+)$/.exec(name)?.[1] ?? 1);
const college = seed >= 9000;
const gid = seed + (college ? COLLEGE_GID_MIN : 0);
const raw = JSON.parse(readFileSync(game!, "utf8"));
const keys = Object.keys(raw.players[0].ratings);
pickShotSpots(raw.events, gid, {
	ratings: {
		keys,
		of: Object.fromEntries(
			raw.players.map((p: any) => [p.pid, keys.map((k) => p.ratings[k])]),
		),
	} as any,
	era: 1,
});
const events = withShotsAt(raw.events) as any[];
const parts = partsOf(events);
if (partNo === "count") {
	console.log(parts.length);
	process.exit(0);
}
const k = Number(partNo);

const began = performance.now();
setNets(await netsForTests());
const tl: any = withSpots(
	compileStaged({
		events,
		players: raw.players,
		gid,
		step: true,
		possession: true,
		floor: false,
		learned: true,
		part: parts[k],
		last: k === parts.length - 1,
		handOn: true,
	} as any) as any,
);
const staged = performance.now() - began;
setFinishes(unpackFinishes(unzipped("public/img/moves/finishes.bin")));
setNet(readNet(unzipped(env.BUGS_NET ?? "public/img/moves/mover.bin")));

showWhole(true);
stageStarts(tl);
const bodies = new Map<number, ReturnType<typeof bodyOf>>();
const bodyFor = (pid: number) => {
	let b = bodies.get(pid);
	if (!b) {
		b = bodyOf(tl.gaits?.get(pid)?.inches ?? 79, 215, MESH_BUILD);
		bodies.set(pid, b);
	}
	return b;
};
const tracks: any[] = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
const roster = tracks.map((tr) => ({ pid: tr.pid as number }));
const clocks = buildClocks(tl, events, college);
const everybody = raw.players.map((p: any) => ({ pid: p.pid, team: p.team }));
const crew = crewFor(
	gid,
	{ tid: 0, abbrev: "AWY", region: "Away", name: "Team" } as any,
	{ tid: 1, abbrev: "HOM", region: "Home", name: "Team" } as any,
	undefined,
	undefined,
	college,
).filter((m) => !m.extra);
const crewOf = new Map(
	crew.map((m) => [
		m.pid,
		{
			body: crewBody(m),
			kind: OFF_KINDS.indexOf(OFF_KINDS.includes(m.role) ? m.role : "other"),
			still: STILL.includes(m.role),
		},
	]),
);
const anims: string[] = [];
const animNo = (a: string) => {
	let i = anims.indexOf(a);
	if (i < 0) {
		i = anims.push(a) - 1;
	}
	return i;
};

// The broadcast's own camera, as courtFrames.ts has it at real speed: what it
// asks for, and its operator's way there. (Not its dodge round the score bug.)
// On a computer's picture, 16:9, and on a phone's, 4:3, where the score bug is
// half as big again (see ScoreBug.tsx MIN_SIZE: 390px wide).
const TV = SPOT_STANDS.tv;
const filming = (
	aspect: number,
	bug: { x0: number; x1: number; y0: number },
) => {
	const op = {} as Operator;
	let half: number | undefined;
	let over: TvOver | undefined;
	return {
		op,
		at: (m: any, t: number, straight: boolean) => {
			const play = tvPlayAt(
				m,
				tl,
				undefined,
				undefined,
				straight ? undefined : over,
			);
			over = play.over;
			const aim = tvShot(
				play,
				TV,
				1,
				1,
				aspect,
				bug,
				straight ? undefined : half,
			);
			half = aim.half;
			operate(
				op,
				aim,
				undefined,
				FRAME / 1000,
				straight,
				straight ? 0 : op.camW * CAM_HOLD,
				FOLLOW_RATES.tv,
			);
			const cam = standCamera(TV, op, 1, aspect * 100, 100);
			return (p: any) => {
				const q = project(cam, p);
				return [q.x / cam.viewW, q.y / cam.viewH] as const;
			};
		},
	};
};
const wideScreen = filming(16 / 9, { x0: 0.27, x1: 0.73, y0: 0.88 });
const phone = filming(4 / 3, { x0: 0.165, x1: 0.835, y0: 0.88 });

const frames: number[] = [];
const men: number[] = [];
const off: number[] = [];
const errors: string[] = [];
const from = Math.max(tl.from ?? 0, Number(env.BUGS_T0 ?? 0));
// (Joined by the next part with the ball in play: its, from there on.)
const end = Math.min(tl.liveJoins?.to ?? tl.end, Number(env.BUGS_T1 ?? 1e12));
let cut = true;
let run = 0;
let ahead = -1;
const fronted = new Set<number>();
let piece = 0;
let n = 0;
// One frame, as it is drawn.
const draw = (t: number) => {
	let m;
	try {
		m = momentAt(tl, t, roster, bodyFor, undefined, cut);
	} catch (error) {
		if (errors.length < 20) {
			errors.push(
				`${t} ${error instanceof Error ? error.stack!.slice(0, 300) : String(error)}`,
			);
		}
		return;
	}
	const on = wideScreen.at(m, t, cut);
	const onPhone = phone.at(m, t, cut);
	cut = false;
	while (piece + 1 < tl.ball.length && tl.ball[piece + 1].t0 <= t) {
		piece += 1;
	}
	const B = m.ball;
	frames.push(
		t,
		run,
		fastAtIn(tl.fast, t),
		gameClockAt(clocks, t) ?? Number.NaN,
		shotClockAt(clocks, t) ?? Number.NaN,
		B.x,
		B.y,
		B.z,
		B.holder ?? -1,
		piece,
		rimX(0),
		...on(B),
		wideScreen.op.camW,
		...onPhone(B),
		...officialsAt(tl, t).flatMap((p) => [p.x, p.y]),
	);
	for (const st of m.players as any[]) {
		const body = bodyFor(st.pid);
		const pose = poseOf(st);
		const held: any =
			st.holding || st.grip !== undefined ? holdOf(st, body, pose) : undefined;
		const sk: any = bonesDrawn(st, body, pose, held);
		men.push(
			n,
			st.pid,
			st.team,
			animNo(st.anim),
			st.moved?.w ?? 0,
			st.x,
			st.y,
			st.z,
			st.yaw,
			st.holding ? 1 : 0,
			st.feet ? (st.feet[0].down ? 1 : 0) : -1,
			st.feet ? (st.feet[1].down ? 1 : 0) : -1,
			...on({ x: st.x, y: st.y, z: 3.2 }),
			on({ x: st.x, y: st.y, z: 0 })[1] - on({ x: st.x, y: st.y, z: 6.5 })[1],
			...onPhone({ x: st.x, y: st.y, z: 3.2 }),
			st.moved?.off.x ?? 0,
			st.moved?.off.y ?? 0,
		);
		for (const v of [
			sk.pelvis,
			sk.chest,
			sk.head,
			sk.armL.root,
			sk.armR.root,
			sk.armL.mid,
			sk.armR.mid,
			sk.armL.end,
			sk.armR.end,
			sk.armL.tip,
			sk.armR.tip,
			sk.legL.root,
			sk.legR.root,
			sk.legL.mid,
			sk.legR.mid,
			sk.legL.end,
			sk.legR.end,
			sk.legL.tip,
			sk.legR.tip,
		]) {
			const w = v ? bodyPoint(st, v) : undefined;
			men.push(w?.x ?? Number.NaN, w?.y ?? Number.NaN, w?.z ?? Number.NaN);
		}
	}
	if (n % OFF_EVERY === 0) {
		const at = { tl, roster: everybody, now: t, moment: m };
		const away = (st: any, body: any, kind: number) => {
			if (st.shown === false) {
				return;
			}
			const sk: any = bonesDrawn(st, body, poseOf(st), undefined);
			const ends = [
				sk.pelvis,
				sk.chest,
				sk.head,
				sk.armL.tip,
				sk.armR.tip,
				sk.legL.mid,
				sk.legR.mid,
				sk.legL.tip,
				sk.legR.tip,
			].flatMap((v) => {
				const w = v ? bodyPoint(st, v) : undefined;
				return [w?.x ?? Number.NaN, w?.y ?? Number.NaN, w?.z ?? Number.NaN];
			});
			const { pid, team, x, y, z, yaw } = st;
			off.push(n, pid, kind, team, animNo(st.anim), x, y, z, yaw, ...ends);
		};
		for (const { st } of benchStates(
			at as any,
			new Set((m.players as any[]).map((q) => q.pid)),
		)) {
			away(st, bodyFor(st.pid), 0);
		}
		for (const st of crewAt(tl, t, crew).states) {
			const who = crewOf.get(st.pid);
			if (who && (!who.still || n % STILL_EVERY === 0)) {
				away(st, who.body, who.kind);
			}
		}
	}
	n += 1;
};
for (let t = from; t < end; t += FRAME) {
	// (A look round the building is a picture of its own.)
	const look = arenaShotAt(tl, t);
	const skipped =
		tl.skips?.some(([a, b]: number[]) => t >= a! && t < b!) ||
		(look !== undefined && look.kind !== "tip");
	if (skipped || fastAt(tl, t) > 1.001) {
		run += cut ? 0 : 1;
		cut = true;
		continue;
	}
	if (lastCut(tl, t) > t - FRAME && !cut) {
		cut = true;
		run += 1;
	}
	if (Math.floor(t / AHEAD) !== ahead) {
		ahead = Math.floor(t / AHEAD);
		const here = roster.map((r) => r.pid).filter((p) => shownAt(tl, p, t));
		for (let z = 0; z < (cut ? 4 : 1); z++) {
			for (const bit of selvesAhead(tl, here, t, cut)) {
				bit();
			}
		}
		// (And everybody as the rest see him, as far on as the court asks: looked up
		// only as a frame wanted it, men already made by then, what goes wrong on a
		// phone for looking sooner was never seen here.)
		withEndsAt(tl, t, () => {
			for (const h of frontsFor(tl, t)) {
				if (!fronted.has(h)) {
					fronted.add(h);
					for (const piece of frontAhead(tl, h)) {
						piece();
					}
				}
			}
		});
	}
	// (The sides change ends at half time: everything asks which way they go.)
	withEndsAt(tl, t, () => draw(t));
}
// (Times run past what a float32 holds to the ms: kept from the part's start.)
const nh = HEAD.length;
for (let i = 0; i < frames.length; i += nh) {
	frames[i]! -= from;
}
const all = new Float32Array(frames.length + men.length);
all.set(frames);
all.set(men, frames.length);
writeFileSync(`${out}.f32`, Buffer.from(all.buffer));
writeFileSync(`${out}.off`, Buffer.from(new Float32Array(off).buffer));

let calls: unknown[] = [];
if (env.BUGS_REFEREE !== "0") {
	try {
		calls = refereed(tl, events, tl.from, undefined, college);
	} catch (error) {
		errors.push(`referee ${String(error).slice(0, 300)}`);
	}
}
const KEPT = [
	"type",
	"t",
	"pid",
	"pid2",
	"pidAst",
	"pidTov",
	"pidStl",
	"pidBlk",
	"pidDefense",
	"pidFoul",
	"pidShooting",
	"outOfBounds",
	"clock",
	"shotClock",
	"kind",
	"spot",
	"fastBreak",
	"desperate",
];
const kept = (o: any, which: readonly string[]) =>
	Object.fromEntries(
		which.filter((q) => o?.[q] !== undefined).map((q) => [q, o[q]]),
	);
const end3 = (e: any) =>
	e === undefined ? undefined : "pid" in e ? e.pid : [e.x, e.y, e.z ?? 0];
writeFileSync(
	`${out}.json`,
	JSON.stringify({
		game: name,
		off: { cols: OFF, kinds: OFF_KINDS, joints: OFF_JOINTS, every: OFF_EVERY },
		college,
		part: k,
		parts: parts.length,
		from,
		end,
		n,
		head: HEAD,
		man: [...MAN, ...JOINTS.flatMap((j) => [`${j}X`, `${j}Y`, `${j}Z`])],
		men: men.length / (MAN.length + JOINTS.length * 3),
		joints: JOINTS,
		anims,
		errors,
		staged,
		took: performance.now() - began,
		players: tracks.map((tr) => {
			const p = raw.players.find((q: any) => q.pid === tr.pid);
			return {
				pid: tr.pid,
				team: tr.team,
				pos: p?.pos,
				inches: tl.gaits?.get(tr.pid)?.inches,
				headR: bodyFor(tr.pid).headR,
				ankleH: bodyFor(tr.pid).ankleH,
				ankleR: bodyFor(tr.pid).ankleR,
				ratings: p?.ratings,
			};
		}),
		calls,
		cuts: tl.cuts,
		clips: tl.clips,
		fast: tl.fast,
		calm: tl.calm,
		skips: tl.skips,
		looks: tl.shots,
		poss: tl.poss,
		beats: tl.beats.map((b: any) => ({
			pre: b.preStart,
			at: b.actionStart,
			end: b.end,
			i: b.i,
			...kept(events[b.i], KEPT),
		})),
		ball: tl.ball.map((s: any) => ({
			k: s.kind,
			t0: s.t0,
			t1: s.t1,
			pid: s.pid,
			style: s.style,
			from: end3(s.from),
			to: end3(s.to),
			dead: s.dead,
			at: s.at,
		})),
		acts: tracks.map((tr) => [
			tr.pid,
			tr.acts.map((a: any) => [a.anim, a.form, a.t0, a.t1, a.jump?.[2]]),
		]),
		fx: tl.fx.map((x: any) =>
			kept(x, ["kind", "t", "pid", "on", "team", "call", "what", "how", "rim"]),
		),
		screens: (tl.screens ?? []).map((s: any) =>
			kept(s, ["t", "screeners", "user", "ball", "handoff"]),
		),
	}),
);
console.log(
	`${name} part ${k} of ${parts.length}: staged ${(staged / 1000).toFixed(1)} s, ${n} frames, ${((performance.now() - began) / 1000).toFixed(1)} s${errors.length ? `, ${errors.length} errors: ${errors[0]}` : ""}`,
);
