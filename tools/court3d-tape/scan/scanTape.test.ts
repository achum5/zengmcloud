// A TOOL, not a check: the tape the AWKWARD-MOMENT SCAN reads (see scan.py
// and README.md here). A whole game staged exactly as the live game stages
// it (shots where the sim had them, stepped, the possession sim, learned
// plays, and every pass compileCourt runs after them), then every man on the
// floor and the ball written down SCAN_HZ times a second: spot, facing,
// animation, height, his drawn joints, and the ball's state. Skipped unless
// asked:
//
//   SCAN_GAMES=/dir/real_11.json,/dir/real_22.json SCAN_DIR=/out \
//     npx vitest run --project basketball tools/court3d-tape/scan/scanTape.test.ts
//
// SCAN_HZ (default 30), SCAN_JOINTS=0 (spots only: about 4x quicker),
// SCAN_WINDOWS=0 (skip noting which stretches the learned engine played),
// SCAN_GID (default 1: the staging's seed, as a game id is in the game),
// SCAN_T1 (ms: only the start of the game, for a quick look), SCAN_SET
// (engine settings to try, JSON: '{"onBallW":4}').
// Writes /out/<game>.f32 (frames) and /out/<game>.json (what they hold and
// the staged game's lines, ball, whistles and possessions).
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { withShotsAt } from "../../../src/common/shotSpots.ts";
import {
	buildClocks,
	gameClockAt,
} from "../../../src/ui/views/LiveGame/court3d/clock.ts";
import { compileCourt } from "../../../src/ui/views/LiveGame/court3d/director.ts";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	fastAtIn,
	gripped,
	holdOf,
	keptDribble,
	onRim,
	poseOf,
	pushedOn,
} from "../../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { withFloor } from "../../../src/ui/views/LiveGame/court3d/floor/inGame.ts";
import {
	handsKeptOff,
	handsOffBodies,
} from "../../../src/ui/views/LiveGame/court3d/handsOff.ts";
import { setNets } from "../../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import {
	bodyOf,
	MESH_BUILD,
	skeleton,
} from "../../../src/ui/views/LiveGame/court3d/poses.ts";

// Ball segment kinds, as numbers in the frames.
const KIND: Record<string, number> = {
	hold: 1,
	fly: 2,
	bounce: 3,
	rest: 4,
	path: 5,
};
// The joints written for each man (world feet), in this order.
const JOINTS = [
	"pelvis",
	"chest",
	"head",
	"kneeR",
	"ankleR",
	"toeR",
	"kneeL",
	"ankleL",
	"toeL",
	"handR",
	"handL",
	// (Then the roots and elbows, for the limbs' own angles - the body
	// scorecard, body.py.)
	"hipR",
	"hipL",
	"shoulderR",
	"shoulderL",
	"elbowR",
	"elbowL",
];
// Frame head: t, fast (as shown by default), fast (whole possessions),
// game clock, ball x y z, ball kind, holder pid, fly from, fly to, dribble
// style (1 hold 2 dribble 3 cross).
const HEAD = 12;
// Per man: pid, x, y, z, yaw, anim, moving, blend weight from the last
// animation, then (with joints) the joints, then each foot down (0/1).
const MAN = 8;
const SLOTS = 10;

const nets = () => {
	const buf = readFileSync("public/img/possessions/engine.bin");
	return parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

test.skipIf(!process.env.SCAN_GAMES)(
	"awkward-moment scan tape",
	() => {
		const engine = nets();
		// (SCAN_SET: engine settings to try, as JSON - see learned/nets.ts.)
		Object.assign(engine.settings, JSON.parse(process.env.SCAN_SET ?? "{}"));
		setNets(engine);
		const hz = Number(process.env.SCAN_HZ ?? 30);
		const step = 1000 / hz;
		const joints = process.env.SCAN_JOINTS !== "0";
		const per = MAN + (joints ? JOINTS.length * 3 + 2 : 0);
		const W = HEAD + SLOTS * per;
		const gid = Number(process.env.SCAN_GID ?? 1);
		const dir = process.env.SCAN_DIR ?? ".";
		mkdirSync(dir, { recursive: true });
		// (Each man as tall as the game draws him - his own height, as the
		// possession sim has it - so a ball goes over a short man's head and
		// into a tall man's as it does in the game. SCAN_BODY=typical: every
		// man 6-7, as tapes before 12-12 had them.)
		const typical = bodyOf(79, 215, MESH_BUILD);
		const own = process.env.SCAN_BODY !== "typical";
		for (const game of process.env.SCAN_GAMES!.split(",")) {
			const raw = JSON.parse(readFileSync(game, "utf8"));
			const events = withShotsAt(raw.events);
			const players = raw.players;
			const name = game
				.split("/")
				.at(-1)!
				.replace(/\.json$/, "");
			const began = Date.now();
			// (As stageCourt has it on every device: see switches.ts,
			// possession/setting.ts, floor/setting.ts.)
			const tl = compileCourt({
				events,
				players,
				gid,
				step: true,
				possession: true,
				floor: false,
				learned: true,
			});
			const staged = Date.now() - began;
			// The stretches the learned engine played (staged again without it
			// and put through withFloor, as compileCourt does inside).
			let windows: [number, number][] | undefined;
			if (process.env.SCAN_WINDOWS !== "0") {
				const bare = compileCourt({
					events,
					players,
					gid,
					step: true,
					possession: true,
					floor: false,
					learned: false,
				});
				windows = withFloor(bare, events, players, gid, engine, gid).played as [
					number,
					number,
				][];
			}
			const bodies = new Map<number, ReturnType<typeof bodyOf>>();
			const bodyFor = (pid: number) => {
				const inches = own ? tl.gaits?.get(pid)?.inches : undefined;
				if (inches === undefined) {
					return typical;
				}
				let b = bodies.get(pid);
				if (!b) {
					b = bodyOf(inches, 215, MESH_BUILD);
					bodies.set(pid, b);
				}
				return b;
			};
			const clocks = buildClocks(tl, events);
			const tracks = [...tl.tracks.values()].filter((t) => t.pid >= 0);
			const anims: string[] = [];
			const animIdx = (a: string) => {
				let i = anims.indexOf(a);
				if (i < 0) {
					i = anims.length;
					anims.push(a);
				}
				return i;
			};
			// (SCAN_T1: only the first that many ms, for a quick look.)
			const n = Math.floor(
				Math.min(tl.end, Number(process.env.SCAN_T1 ?? Infinity)) / step,
			);
			const out = new Float32Array(n * W).fill(Number.NaN);
			let k = 0;
			for (let f = 0; f < n; f++) {
				const t = f * step;
				while (k + 1 < tl.ball.length && tl.ball[k + 1]!.t0 <= t) {
					k++;
				}
				const seg: any = tl.ball[k];
				const b = evalBall(tl, t, bodyFor);
				const o = f * W;
				out[o] = t;
				out[o + 1] = fastAtIn(tl.fast, t);
				out[o + 2] = fastAtIn(tl.calm ?? tl.fast, t);
				out[o + 3] = gameClockAt(clocks, t) ?? Number.NaN;
				out[o + 4] = b.x;
				out[o + 5] = b.y;
				out[o + 6] = b.z;
				const live = seg && seg.t0 <= t;
				out[o + 7] = live ? (KIND[seg.kind] ?? 0) : 0;
				out[o + 8] = live && seg.kind === "hold" ? seg.pid : -1;
				out[o + 9] =
					live && seg.kind === "fly" && "pid" in seg.from ? seg.from.pid : -1;
				out[o + 10] =
					live && seg.kind === "fly" && "pid" in seg.to ? seg.to.pid : -1;
				out[o + 11] =
					live && seg.kind === "hold"
						? seg.style === "cross"
							? 3
							: seg.style === "dribble"
								? 2
								: 1
						: 0;
				// (Everybody on the floor first: each man's hands kept off the
				// rest as the picture has them - see scene.ts momentNow.)
				const sts: any[] = [];
				for (const tr of tracks) {
					if (sts.length >= SLOTS) {
						break;
					}
					const st: any = evalPlayer(tl, tr.pid, t);
					if (st.shown) {
						sts.push(st);
					}
				}
				if (joints) {
					handsOffBodies(sts, bodyFor);
				}
				let slot = 0;
				for (const st of sts) {
					const tr = { pid: st.pid };
					const p = o + HEAD + slot * per;
					slot++;
					out[p] = tr.pid;
					out[p + 1] = st.x;
					out[p + 2] = st.y;
					out[p + 3] = st.z;
					out[p + 4] = st.yaw;
					out[p + 5] = animIdx(st.anim);
					out[p + 6] = st.moving ? 1 : 0;
					out[p + 7] = st.from?.w ?? 0;
					if (!joints) {
						continue;
					}
					const q = poseOf(st);
					const body = bodyFor(st.pid);
					const held =
						st.holding || st.grip !== undefined
							? holdOf(st, body, q)
							: undefined;
					const sk: any = handsKeptOff(
						pushedOn(
							held
								? gripped(held.sk, st, body, q)
								: keptDribble(onRim(skeleton(body, q), st, body), st),
							st,
							body,
						),
						st,
					);
					const pts = [
						sk.pelvis,
						sk.chest,
						sk.head,
						sk.legR.mid,
						sk.legR.end,
						sk.legR.tip ?? sk.legR.end,
						sk.legL.mid,
						sk.legL.end,
						sk.legL.tip ?? sk.legL.end,
						sk.armR.end,
						sk.armL.end,
						sk.legR.root,
						sk.legL.root,
						sk.armR.root,
						sk.armL.root,
						sk.armR.mid,
						sk.armL.mid,
					];
					for (let j = 0; j < pts.length; j++) {
						const w = bodyPoint(st, pts[j]);
						out[p + MAN + j * 3] = w.x;
						out[p + MAN + j * 3 + 1] = w.y;
						out[p + MAN + j * 3 + 2] = w.z;
					}
					const fe = st.feet;
					out[p + MAN + JOINTS.length * 3] = fe ? (fe[0].down ? 1 : 0) : -1;
					out[p + MAN + JOINTS.length * 3 + 1] = fe ? (fe[1].down ? 1 : 0) : -1;
				}
			}
			writeFileSync(`${dir}/${name}.f32`, Buffer.from(out.buffer));
			const keepEvent = (i: number) => {
				const e = events[i] as any;
				const keep: any = {};
				for (const key of [
					"type",
					"t",
					"pid",
					"pid2",
					"pidAst",
					"pidTov",
					"pidDefense",
					"pidFoul",
					"pidShooting",
					"outOfBounds",
					"clock",
					"shotClock",
				]) {
					if (e?.[key] !== undefined) {
						keep[key] = e[key];
					}
				}
				return keep;
			};
			const meta = {
				game: name,
				gid,
				hz,
				step,
				n,
				W,
				HEAD,
				MAN,
				SLOTS,
				per,
				joints: joints ? JOINTS : [],
				end: tl.end,
				staged,
				anims,
				players: tracks.map((tr) => {
					const p = players.find((q: any) => q.pid === tr.pid);
					return {
						pid: tr.pid,
						team: tr.team,
						pos: p?.pos,
						hgt: p?.ratings?.hgt,
						// (His head's size, as drawn: the top of it is the head
						// joint and 1.375 of this over it.)
						headR: bodyFor(tr.pid).headR,
					};
				}),
				poss: tl.poss,
				cuts: tl.cuts,
				// (The picture in close on a man - the interview: cut to and
				// back from, the court out of it.)
				closeUps: (tl.closeUps ?? []).map((c: any) => [c.t0, c.t1]),
				fast: tl.fast,
				calm: tl.calm,
				windows,
				beats: tl.beats.map((b) => ({
					i: b.i,
					pre: Math.round(b.preStart),
					at: Math.round(b.actionStart),
					end: Math.round(b.end),
					...keepEvent(b.i),
				})),
				ball: tl.ball.map((s: any) => ({
					k: s.kind,
					t0: Math.round(s.t0),
					t1: s.t1 !== undefined ? Math.round(s.t1) : undefined,
					pid: s.pid,
					style: s.style,
					from: s.from?.pid,
					to: s.to?.pid,
					dead: s.dead,
				})),
				fx: tl.fx.map((x) => ({
					kind: x.kind,
					t: Math.round(x.t),
					pid: x.pid,
					call: x.call,
					what: x.what,
					team: x.team,
				})),
				screens: (tl.screens ?? []).map((s) => ({
					t: Math.round(s.t),
					screeners: s.screeners,
					user: s.user,
					ball: s.ball,
				})),
			};
			writeFileSync(`${dir}/${name}.json`, JSON.stringify(meta));
			console.log(
				`${name}: staged ${staged} ms, ${n} frames, ${Date.now() - began} ms`,
			);
		}
	},
	7_200_000,
);
