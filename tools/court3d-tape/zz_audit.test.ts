// SCRATCH (never commit): the whole game as the game stages it (stageCourt:
// shots where the sim had them, stepped, possession sim, learned plays), every
// 0.1 s, all men and the ball, written as binary for the brain audit.
//   AUD_GAMES=a.json,b.json AUD_DIR=/out npx vitest run --project basketball tools/court3d-tape/zz_audit.test.ts
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { withShotsAt } from "../../src/common/shotSpots.ts";
import {
	buildClocks,
	gameClockAt,
} from "../../src/ui/views/LiveGame/court3d/clock.ts";
import { compileCourt } from "../../src/ui/views/LiveGame/court3d/director.ts";
import {
	evalBall,
	evalPlayer,
	fastAtIn,
} from "../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { setNets } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import { bodyOf } from "../../src/ui/views/LiveGame/court3d/poses.ts";

const body = bodyOf();
const STEP = 100;
const KIND: Record<string, number> = {
	hold: 1,
	fly: 2,
	bounce: 3,
	rest: 4,
	path: 5,
};

if (process.env.ABSURD) (globalThis as any).__ABSURD = true;
if (process.env.HP) (globalThis as any).__HP = +process.env.HP;
if (process.env.GC) (globalThis as any).__GC = true;
if (process.env.CH) (globalThis as any).__CH = +process.env.CH;
if (process.env.KU) (globalThis as any).__KU = true;
if (process.env.KU3) (globalThis as any).__KU3 = true;
if (process.env.KU2) (globalThis as any).__KU2 = +process.env.KU2;
if (process.env.CA) (globalThis as any).__CA = +process.env.CA;
if (process.env.GB) (globalThis as any).__GB = +process.env.GB;
if (process.env.BRK) (globalThis as any).__BRK = true;
if (process.env.GBM) (globalThis as any).__GBM = true;
if (process.env.NOREST) (globalThis as any).__NOREST = true;
if (process.env.IAM) (globalThis as any).__IAM = +process.env.IAM;
if (process.env.CM) (globalThis as any).__CM = true;
if (process.env.CMOFF) (globalThis as any).__CMOFF = true;
if (process.env.EF) (globalThis as any).__EF = true;
if (process.env.TOL) (globalThis as any).__TOL = Number(process.env.TOL);
if (process.env.CMG) (globalThis as any).__CMG = Number(process.env.CMG);
if (process.env.E1) (globalThis as any).__E1 = true;
if (process.env.E2) (globalThis as any).__E2 = true;
if (process.env.E3) (globalThis as any).__E3 = true;
if (process.env.E4) (globalThis as any).__E4 = true;
if (process.env.NOCUT) (globalThis as any).__NOCUT = true;
if (process.env.NOPLACE) (globalThis as any).__NOPLACE = true;
if (process.env.CM2) {
	(globalThis as any).__CM2 = true;
	(globalThis as any).__CM = true;
}
if (process.env.SM) (globalThis as any).__SM = +process.env.SM;
if (process.env.GL) (globalThis as any).__GL = +process.env.GL;
if (process.env.CAF) (globalThis as any).__CAF = +process.env.CAF;
test.skipIf(!process.env.AUD_GAMES)(
	"audit tape",
	() => {
		const buf = readFileSync(
			process.env.AUD_BIN ?? "public/img/possessions/engine.bin",
		);
		setNets(
			parseNets(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		);
		for (const game of process.env.AUD_GAMES!.split(",")) {
			const raw = JSON.parse(readFileSync(game, "utf8"));
			const events = withShotsAt(raw.events);
			const players = raw.players;
			const name =
				game
					.split("/")
					.at(-1)!
					.replace(/\.json$/, "") + (process.env.AUD_SUFFIX ?? "");
			if (process.env.AUD_DBG) {
				(globalThis as any).__runs = [];
				(globalThis as any).__goLog = [];
				(globalThis as any).__dl = [];
				(globalThis as any).__snap = {};
				(globalThis as any).__chase = [];
				(globalThis as any).__cs = [];
			}
			const began = Date.now();
			let pre: any;
			const dir0 = process.env.AUD_DIR ?? ".";
			if (process.env.AUD_LRN) (globalThis as any).__lrnDbg = [];
			const ownLists: any[] = [];
			const goLog: any[] = [];
			const whyNot: any = {};
			const agentInfo: any = {};
			(globalThis as any).__agentInfo = process.env.AUD_WHY
				? agentInfo
				: undefined;
			(globalThis as any).__whyNot = process.env.AUD_WHY ? whyNot : undefined;
			(globalThis as any).__goLog = process.env.AUD_GOLOG ? goLog : undefined;
			(globalThis as any).__thr = process.env.AUD_THR ? [] : undefined;
			const chaseDbg: any[] = [];
			(globalThis as any).__chaseDbg = process.env.AUD_CHASE
				? chaseDbg
				: undefined;
			(globalThis as any).__own = process.env.AUD_OWN ? ownLists : undefined;
			(globalThis as any).__preFloor = process.env.AUD_PRE
				? (t: any) => {
						pre = structuredClone(t);
					}
				: undefined;
			(globalThis as any).__upLog = process.env.AUD_UP ? [] : undefined;
			(globalThis as any).__laid = process.env.AUD_LAID ? {} : undefined;
			(globalThis as any).__agentRuns = process.env.AUD_AG ? [] : undefined;
			(globalThis as any).__agentMan = process.env.AUD_AG ? [] : undefined;
			const tl = compileCourt({
				events,
				players,
				gid: Number(process.env.AUD_GID ?? 1),
				step: true,
				possession: true,
				floor: false,
				learned: process.env.AUD_LEARNED !== "0",
			});
			const staged = Date.now() - began;
			const writeTape = (tl: any, name: string) => {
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
				const fastD = tl.fast;
				const fastW = tl.calm ?? tl.fast;
				const W = 11 + tracks.length * 6;
				const n = Math.floor(tl.end / STEP);
				const out = new Float32Array(n * W);
				let k = 0;
				for (let f = 0; f < n; f++) {
					const t = f * STEP;
					while (k + 1 < tl.ball.length && tl.ball[k + 1]!.t0 <= t) {
						k++;
					}
					const seg = tl.ball[k];
					const b = evalBall(tl, t, () => body);
					const o = f * W;
					out[o] = t;
					out[o + 1] = fastAtIn(fastD, t);
					out[o + 2] = fastAtIn(fastW, t);
					out[o + 3] = gameClockAt(clocks, t) ?? Number.NaN;
					out[o + 4] = b.x;
					out[o + 5] = b.y;
					out[o + 6] = b.z;
					out[o + 7] = seg?.kind === "hold" ? seg.pid : -1;
					out[o + 8] = seg && seg.t0 <= t ? (KIND[seg.kind] ?? 0) : 0;
					out[o + 9] =
						seg?.kind === "fly" && "pid" in seg.from ? seg.from.pid : -1;
					out[o + 10] =
						seg?.kind === "fly" && "pid" in seg.to ? seg.to.pid : -1;
					for (let j = 0; j < tracks.length; j++) {
						const q = evalPlayer(tl, tracks[j]!.pid, t);
						const p = o + 11 + j * 6;
						out[p] = q.x;
						out[p + 1] = q.y;
						out[p + 2] = q.yaw;
						out[p + 3] = animIdx(q.anim);
						out[p + 4] = q.shown ? 1 : 0;
						out[p + 5] = q.z;
					}
				}
				const dir = process.env.AUD_DIR ?? "."; // in writeTape
				writeFileSync(`${dir}/${name}.f32`, Buffer.from(out.buffer));
				const ev = (i: number) => {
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
						"on",
						"clock",
						"shotClock",
					]) {
						if (e?.[key] !== undefined) {
							keep[key] = e[key];
						}
					}
					return keep;
				};
				writeFileSync(
					`${dir}/${name}.json`,
					JSON.stringify({
						game: name,
						W,
						n,
						step: STEP,
						end: tl.end,
						staged,
						players: tracks.map((tr) => ({ pid: tr.pid, team: tr.team })),
						anims,
						poss: tl.poss,
						cuts: tl.cuts,
						fast: tl.fast,
						calm: tl.calm,
						played: (tl as any).playedWins,
						beats: tl.beats.map((b) => ({
							i: b.i,
							pre: Math.round(b.preStart),
							at: Math.round(b.actionStart),
							end: Math.round(b.end),
							...ev(b.i),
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
					}),
				);
			};
			writeTape(tl, name);
			if ((globalThis as any).__lrnDbg) {
				writeFileSync(
					`${dir0}/${name}.lrn.json`,
					JSON.stringify((globalThis as any).__lrnDbg),
				);
				(globalThis as any).__lrnDbg = [];
			}
			if (process.env.AUD_WHY) {
				writeFileSync(`${dir0}/${name}.why.json`, JSON.stringify(whyNot));
			}
			if (process.env.AUD_WHY) {
				writeFileSync(`${dir0}/${name}.ai.json`, JSON.stringify(agentInfo));
			}
			if (process.env.AUD_GOLOG) {
				writeFileSync(`${dir0}/${name}.go.json`, JSON.stringify(goLog));
			}
			if (process.env.AUD_THR) {
				writeFileSync(
					`${dir0}/${name}.thr.json`,
					JSON.stringify((globalThis as any).__thr),
				);
			}
			if (process.env.AUD_CHASE) {
				writeFileSync(
					`${dir0}/${name}.chase.json`,
					JSON.stringify(
						chaseDbg.map((r: number[]) =>
							r.map((v) => Math.round(v * 100) / 100),
						),
					),
				);
			}
			if (process.env.AUD_OWN) {
				const out: Record<number, number[]> = {};
				for (const m of ownLists) {
					for (const [pid, list] of m) {
						(out[pid] ??= []).push(...list.map((q: any) => Math.round(q[0])));
					}
				}
				writeFileSync(`${dir0}/${name}.own.json`, JSON.stringify(out));
			}
			if (pre) {
				writeTape(pre, name + "_pre");
			}
			if ((globalThis as any).__agentRuns)
				writeFileSync(
					`${dir0}/${name}_ag.json`,
					JSON.stringify({
						runs: (globalThis as any).__agentRuns,
						man: (globalThis as any).__agentMan,
					}),
				);
			if ((globalThis as any).__laid)
				writeFileSync(
					`${dir0}/${name}_laid.json`,
					JSON.stringify((globalThis as any).__laid),
				);
			if ((globalThis as any).__upLog)
				writeFileSync(
					`${dir0}/${name}_up.json`,
					JSON.stringify((globalThis as any).__upLog),
				);
			if (process.env.AUD_DBG) {
				writeFileSync(
					`${dir0}/${name}.dbg.json`,
					JSON.stringify({
						runs: (globalThis as any).__runs,
						goLog: (globalThis as any).__goLog,
						dl: (globalThis as any).__dl,
						snap: (globalThis as any).__snap,
						chase: (globalThis as any).__chase,
						cs: (globalThis as any).__cs,
						tracks: [...tl.tracks.values()]
							.filter((t: any) => t.pid >= 0)
							.map((tr: any) => ({
								pid: tr.pid,
								team: tr.team,
								moves: tr.moves.map((m: any) => [
									Math.round(m.t0),
									Math.round(m.t1),
									+m.from.x.toFixed(2),
									+m.from.y.toFixed(2),
									+m.to.x.toFixed(2),
									+m.to.y.toFixed(2),
									m.anim,
								]),
							})),
					}),
				);
			}
			console.log(`${name}: staged ${staged} ms, ${Date.now() - began} ms`);
		}
	},
	7_200_000,
);
