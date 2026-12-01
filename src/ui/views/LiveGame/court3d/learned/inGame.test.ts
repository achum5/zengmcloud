// The learned engine in a staged game: the shots it plays end as the game
// has them - the same man letting it go from his spot on the tick - and
// every man in them goes no faster than a man can.
import { afterAll, beforeAll, expect, test } from "vitest";
import { compileCourt } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import { shotWindows, withFloor } from "../floor/inGame.ts";
import { fakeGame, gidOf } from "../testGame.ts";
import { setNets } from "./load.ts";
import { type Nets, parseNets } from "./nets.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
	setNets(N);
});
afterAll(() => {
	setNets(undefined);
});

test("the learned engine plays a game's shots to the game's word", () => {
	const seed = "learned";
	const { events, players } = fakeGame(seed, 40);
	const input = {
		events,
		players,
		gid: gidOf(seed),
		step: true,
		possession: true,
	};
	const t0 = performance.now();
	const plain = compileCourt(input);
	const t1 = performance.now();
	const tl = compileCourt({ ...input, learned: true });
	const t2 = performance.now();
	// (Played again on the director's to count: the same windows.)
	const wins = shotWindows(plain, events, 24_000);
	const again = withFloor(plain, events, players, gidOf(seed), N);
	console.log(
		`staged ${((t1 - t0) / 1000).toFixed(1)} s, learned ${((t2 - t1) / 1000).toFixed(1)} s; played ${again.played.length} of ${wins.length} shots, ${(
			again.played.reduce((s, [a, b]) => s + b - a, 0) / 1000
		).toFixed(0)} s of play`,
	);
	expect(again.played.length).toBeGreaterThan(wins.length * 0.8);
	let worst = 0;
	// (Off the dribble, he picks the ball up as his shot begins: not still
	// dribbling it under him as he goes up into it.)
	const dribbled: string[] = [];
	for (const w of wins) {
		const shot = again.played.find(([, r]) => r === w.release);
		if (!shot) {
			continue;
		}
		const tr = tl.tracks.get(w.shooter)!;
		const at = floorSpotOf(tr, w.release)!;
		worst = Math.max(worst, Math.hypot(at.x - w.at.x, at.y - w.at.y));
		if (!w.lose) {
			const act = tr.acts.find(
				(a) => a.t0 >= w.release - 1200 && a.t0 < w.release && a.t1 > w.release,
			);
			const from = act?.t0 ?? w.release - 1;
			const on = tl.ball.filter((s) => s.t0 <= from).at(-1);
			for (const s of [
				on,
				...tl.ball.filter((s) => s.t0 > from && s.t0 < w.release),
			]) {
				if (s?.kind === "hold" && s.pid === w.shooter && s.style !== "hold") {
					dribbled.push(`${Math.round(w.release)} ${w.shooter}`);
				}
			}
		}
		for (const pid of tl.tracks.keys()) {
			const t = tl.tracks.get(pid)!;
			if (pid < 0) {
				continue;
			}
			for (let s = shot[0]; s < shot[1] - 100; s += 100) {
				const a = floorSpotOf(t, s);
				const b = floorSpotOf(t, s + 100);
				if (a && b) {
					expect(Math.hypot(b.x - a.x, b.y - a.y)).toBeLessThan(3.4);
				}
			}
		}
	}
	expect(worst).toBeLessThan(2.5);
	expect(dribbled).toEqual([]);
	// Nobody throws it who has not got it: a pass or a shot from the man it
	// was last in the hands of, never from somebody else's.
	const notHis: string[] = [];
	let had: number | undefined;
	for (const s of tl.ball) {
		if (
			s.kind === "fly" &&
			!s.dead &&
			"pid" in s.from &&
			had !== undefined &&
			s.from.pid !== had
		) {
			notHis.push(`${Math.round(s.t0)}: ${s.from.pid}, ${had} had it`);
		}
		had = s.kind === "hold" ? s.pid : undefined;
	}
	expect(notHis).toEqual([]);
}, 600_000);
