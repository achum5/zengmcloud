// line.mjs GAME.json PART,PART.. OUT.jsonl : where the feet of every jump
// shooter are as he goes up, against the three point line.
import { appendFileSync, readFileSync } from "node:fs";
import process from "node:process";
import { gunzipSync } from "node:zlib";
import { COLLEGE_GID_MIN } from "../../src/common/collegeGid.ts";
import { pickShotSpots, withShotsAt } from "../../src/common/shotSpots.ts";
import { courtMarksFor } from "../../src/common/courtMarks.ts";
import { compileStaged } from "../../src/ui/views/LiveGame/court3d/director.ts";
import { bodyPoint, holdOf, poseOf, selvesAhead, shownAt, stageStarts, whereIs } from "../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { rimX, withEndsAt } from "../../src/ui/views/LiveGame/court3d/geometry.ts";
import { bonesDrawn } from "../../src/ui/views/LiveGame/court3d/handsOff.ts";
import { netsForTests } from "../../src/ui/views/LiveGame/court3d/learned/forTests.ts";
import { setNets } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { setFinishes, unpackFinishes } from "../../src/ui/views/LiveGame/court3d/moves/finish.ts";
import { setNet } from "../../src/ui/views/LiveGame/court3d/mover/men.ts";
import { readNet } from "../../src/ui/views/LiveGame/court3d/mover/net.ts";
import { partsOf } from "../../src/ui/views/LiveGame/court3d/parts.ts";
import { showWhole } from "../../src/ui/views/LiveGame/court3d/pictureSpeed.ts";
import { bodyOf, MESH_BUILD } from "../../src/ui/views/LiveGame/court3d/poses.ts";
import { momentAt } from "../../src/ui/views/LiveGame/court3d/scene.ts";
import { withSpots } from "../../src/ui/views/LiveGame/court3d/shotSpots.ts";

const FRAME = 1000 / 60;
const unzipped = (file: string) => {
	const b = readFileSync(file);
	return new Uint8Array(b[0] === 0x1f ? gunzipSync(b) : b);
};
const [game, partNos, out] = process.argv.slice(2);
const seed = Number(/(\d+)\.json$/.exec(game!)![1]);
const college = seed >= 9000;
const gid = seed + (college ? COLLEGE_GID_MIN : 0);
const raw = JSON.parse(readFileSync(game!, "utf8"));
const keys = Object.keys(raw.players[0].ratings);
pickShotSpots(raw.events, gid, {
	ratings: { keys, of: Object.fromEntries(raw.players.map((p: any) => [p.pid, keys.map((k) => p.ratings[k])])) } as any,
	era: 1,
});
const events = withShotsAt(raw.events) as any[];
const parts = partsOf(events);
const M = courtMarksFor(college);
const INTO = Number(process.env.INTO ?? 2500);
setNets(await netsForTests());
setFinishes(unpackFinishes(unzipped("public/img/moves/finishes.bin")));
setNet(readNet(unzipped("public/img/moves/mover.bin")));
showWhole(true);
const want = partNos === "all" ? parts.map((_, i) => i) : partNos!.split(",").map(Number);
for (const k of want) {
	const began = performance.now();
	const wins: number[][] = ((globalThis as any).__wins = []);
	const tl: any = withSpots(
		compileStaged({ events, players: raw.players, gid, step: true, possession: true, floor: false, learned: true, part: parts[k], last: k === parts.length - 1, handOn: true } as any) as any,
	);
	const staged = performance.now() - began;
	if (process.env.WINS) {
		appendFileSync(out!, wins.map((w) => JSON.stringify(w)).join("\n") + "\n");
		continue;
	}
	stageStarts(tl);
	const bodies = new Map<number, any>();
	const bodyFor = (pid: number) => {
		let b = bodies.get(pid);
		if (!b) bodies.set(pid, (b = bodyOf(tl.gaits?.get(pid)?.inches ?? 79, 215, MESH_BUILD)));
		return b;
	};
	const roster = [...tl.tracks.values()].filter((tr: any) => tr.pid >= 0).map((tr: any) => ({ pid: tr.pid as number }));
	const from = tl.from ?? 0;
	const end = tl.liveJoins?.to ?? tl.end;
	const rows: string[] = [];
	for (const b of tl.beats) {
		const e = events[b.i];
		if (!["fgaTp", "fgaTpFake", "fgaMidRange"].includes(e.type) || !e.at) continue;
		const fly = tl.ball.find((s: any) => s.kind === "fly" && s.from?.pid === e.pid && s.to?.pid === undefined && s.t0 >= b.preStart - 1 && s.t0 < b.end + 3000 && s.to.z > 7);
		if (!fly || fly.t0 < from || fly.t0 >= end) continue;
		const R = fly.t0;
		const tr = tl.tracks.get(e.pid);
		const act = tr.acts.findLast((a: any) => a.t0 <= R && a.t1 > R);
		const t00 = Math.max(from, R - INTO);
		const seen: any[] = [];
		let cut = true;
		for (let t = R - Math.floor((R - t00) / FRAME) * FRAME; t <= R + 1; t += FRAME) {
			withEndsAt(tl, t, () => {
				const here = roster.map((r) => r.pid).filter((p) => shownAt(tl, p, t));
				for (const bit of selvesAhead(tl, here, t, cut)) bit();
				const m: any = momentAt(tl, t, roster, bodyFor, undefined, cut);
				cut = false;
				const st = m.players.find((q: any) => q.pid === e.pid);
				if (!st) return;
				const body = bodyFor(st.pid);
				const pose = poseOf(st);
				const held: any = st.holding || st.grip !== undefined ? holdOf(st, body, pose) : undefined;
				const sk: any = bonesDrawn(st, body, pose, held);
				const rx = rimX(tr.team);
				const past = (x: number, y: number) => {
					const deep = Math.abs(x - (rx < 47 ? 0 : 94));
					const d = Math.hypot(x - rx, y - 25) - M.arc;
					const s = Math.abs(y - 25) - M.corner;
					return deep < 14 && Math.abs(y - 25) > M.corner - 3 ? Math.max(d, s) : d;
				};
				const feet = [sk.legL, sk.legR].map((leg: any) => {
					const a = bodyPoint(st, leg.end);
					const q = bodyPoint(st, leg.tip);
					return { z: Math.min(a.z - 0.27, q.z - 0.05), toe: past(q.x, q.y), ank: past(a.x, a.y), x: q.x, y: q.y };
				});
				const P = bodyPoint(st, sk.pelvis);
				const off = st.moved?.off ?? { x: 0, y: 0 };
				const plan = whereIs(tl, e.pid, t);
				seen.push({ t: t - R, feet, hip: past(P.x, P.y), root: past(st.x, st.y), sent: past(st.x - off.x, st.y - off.y), plan: past(plan.x, plan.y), w: st.moved?.w ?? 0, x: st.x, y: st.y, sx: st.x - off.x, sy: st.y - off.y, rx,
					planned: st.feet?.map((f: any) => f.down) });
			});
		}
		if (!seen.length) continue;
		const rx = seen.at(-1).rx;
		const ax = seen.at(-1).rx < 47 === e.at.x < 47 ? e.at : { x: 94 - e.at.x, y: 50 - e.at.y };
		const deep = Math.abs(ax.x - (rx < 47 ? 0 : 94));
		const asked = deep < 14 && Math.abs(ax.y - 25) > M.corner - 3 ? Math.max(Math.hypot(ax.x - rx, ax.y - 25) - M.arc, Math.abs(ax.y - 25) - M.corner) : Math.hypot(ax.x - rx, ax.y - 25) - M.arc;
		// (Each foot where it was last on the floor.)
		const last = [0, 1].map((f) => seen.findLast((s) => s.feet[f].z < 0.12));
		const upAt = Math.max(...last.map((s) => s?.t ?? -9999));
		rows.push(JSON.stringify({
			g: seed, k, i: b.i, R, pid: e.pid, type: e.type, kind: e.kind, asked, deep, side: ax.y < 25 ? -1 : 1, across: Math.abs(ax.y - 25),
			anim: act?.anim, form: act?.form, actIn: act ? R - act.t0 : undefined,
			toes: last.map((s, f) => s?.feet[f].toe), tipT: last.map((s) => s?.t), upAt, lift: act?.jump ? act.t0 + act.jump[0] * (act.t1 - act.t0) - R : undefined, off: act?.jump ? seen.findLast((q) => q.t <= act.t0 + act.jump[0] * (act.t1 - act.t0) - R + 1)?.sent : undefined, ends: [rx, ax.x, ax.y],
			relToes: seen.at(-1).feet.map((f: any) => f.toe),
			at: [-600, -400, -200, 0].map((d) => { const s = seen.findLast((q) => q.t <= d + 1); return s && { root: s.root, sent: s.sent, x: s.sx, y: s.sy, w: s.w, feet: s.feet.map((f: any) => [f.toe, f.z]) }; }),
			tr: process.env.FULL ? seen : undefined,
		}));
	}
	if (rows.length) appendFileSync(out!, rows.join("\n") + "\n");
	console.log(`${seed} ${k}: staged ${(staged / 1000).toFixed(1)} s, ${rows.length} shots, ${((performance.now() - began) / 1000).toFixed(1)} s`);
}
