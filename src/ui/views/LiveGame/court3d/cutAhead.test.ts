import { assert, describe, test } from "vitest";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { inOnePicture } from "./evaluate.ts";
import { forNext, nextBegun } from "./keepRound.ts";
import { bodyOf } from "./poses.ts";
import { cutAhead, hoopsAndBalls, momentAt } from "./scene.ts";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import { startsOf } from "./starts.ts";
import { withStarts } from "./startsKept.ts";
import { compile, gidOf } from "./testGame.ts";

// A CUT WORKED OUT AHEAD (see scene.ts cutAhead): the frame cut to finds next
// to all of it there, and it is the picture it would have been.

const SEED = "cutAhead";
const staged = () => {
	const { tl } = compile(SEED, 24);
	// (Every man's steps come with a game, as its builder planned them. With
	// none a cut begins them a moment back, and what was asked for first
	// decides which moment.)
	withStarts(tl, startsOf(tl));
	return {
		tl,
		crew: crewFor(
			gidOf(SEED),
			{ colors: ["#1d428a", "#ffc72c", "#ffffff"] },
			{ colors: ["#ce1141", "#000000", "#ffffff"] },
		),
		roster: [...tl.tracks.keys()].map((pid) => ({ pid })),
	};
};
const body = bodyOf();
const bodyFor = () => body;

// How much is worked out by it and kept: everything that is, is put in a map.
const putBy = (f: () => void): number => {
	const { set } = Map.prototype;
	let n = 0;
	// oxlint-disable-next-line no-extend-native
	Map.prototype.set = function (k, v) {
		n += 1;
		return set.call(this, k, v);
	};
	try {
		f();
	} finally {
		// oxlint-disable-next-line no-extend-native
		Map.prototype.set = set;
	}
	return n;
};

describe("a cut worked out ahead", () => {
	test("little is left for the frame cut to, and it looks the same", () => {
		const cold = staged();
		const ahead = staged();
		const show = ({ tl, crew, roster }: typeof cold, t: number) => {
			const m = momentAt(tl, t, roster, bodyFor, undefined, true);
			return { m, crew: crewAt(tl, t, crew) };
		};
		const left = [0, 0];
		let most = 0;
		for (let i = 1; i <= 8; i++) {
			const t = (cold.tl.end * i) / 9;
			let was: ReturnType<typeof show>;
			let is: ReturnType<typeof show>;
			left[0]! += putBy(() => {
				was = show(cold, t);
			});
			const pieces = cutAhead(ahead.tl, t, ahead.roster, bodyFor, ahead.crew);
			const each = pieces.map(putBy);
			left[1]! += putBy(() => {
				is = show(ahead, t);
			});
			most = Math.max(
				most,
				Math.max(...each) / each.reduce((a, b) => a + b, 0),
			);
			assert.strictEqual(is!.m.players.length, was!.m.players.length);
			for (const [k, p] of is!.m.players.entries()) {
				const q = was!.m.players[k]!;
				assert.strictEqual(p.pid, q.pid);
				assert.isBelow(Math.hypot(p.x - q.x, p.y - q.y), 0.05);
			}
			const ball = [is!.m.ball, was!.m.ball] as const;
			assert.isBelow(
				Math.hypot(
					ball[0].x - ball[1].x,
					ball[0].y - ball[1].y,
					ball[0].z - ball[1].z,
				),
				0.2,
			);
			for (const [k, s] of is!.crew.states.entries()) {
				const q = was!.crew.states[k]!;
				assert.isBelow(Math.hypot(s.x - q.x, s.y - q.y), 0.02);
			}
		}
		assert.isBelow(left[1]! / left[0]!, 0.15);
		// (And no one piece of it most of the work.)
		assert.isBelow(most, 0.35);
	});

	// (Room for so many steps of the play and of the next: the play's own had
	// what was made ready for the next out again before it was cut to.)
	test("and all of it still there, made ready from the start of a long play before", () => {
		const left = [true, false].map((held) => {
			const { tl, crew, roster } = staged();
			const from = tl.end * 0.3;
			const next = tl.end * 0.8;
			const show = (t: number, cut: boolean) => {
				momentAt(tl, t, roster, bodyFor, { rate: 1, wall: t }, cut);
			};
			const cold = putBy(() => {
				show(next, true);
			});
			// (Put out again, what that kept: another long play.)
			for (let t = from - 12_000; t < from; t += 40) {
				show(t, t === from - 12_000);
			}
			const made = nextBegun();
			const pieces = cutAhead(tl, next, roster, bodyFor, crew);
			const share = Math.ceil(pieces.length / 30);
			for (let t = from; t < from + 9000; t += 40) {
				show(t, t === from);
				for (const piece of pieces.splice(0, share)) {
					inOnePicture(held ? () => forNext(made, piece) : piece);
				}
			}
			assert.strictEqual(pieces.length, 0);
			return (
				putBy(() => {
					show(next, true);
				}) / cold
			);
		});
		assert.isBelow(left[0]!, 0.15);
		assert.isAbove(left[1]!, 2 * left[0]!);
	});

	// (Between two key plays - see lapse.ts: nothing there is worked out yet, nor
	// wanted. Whether the ball was hitting the floor was asked of the game itself,
	// everybody round it worked out from nothing for it: up to 1.4 s of a phone's
	// thread.)
	test("run through too fast for anybody to be made out, the ball is drawn with nothing worked out", () => {
		const { tl, roster } = staged();
		const cam = makeCamera(
			{ x: 47, width: 60, y: 24 } as Parameters<typeof makeCamera>[0],
			390,
			300,
			MAIN_RIG,
		);
		const ctx = new Proxy(
			{},
			{ get: () => () => undefined, set: () => true },
		) as Parameters<ReturnType<typeof hoopsAndBalls>[number]["draw"]>[0];
		for (let i = 0; i < 20; i++) {
			const t = tl.end * (0.2 + 0.03 * i);
			const moment = momentAt(tl, t, roster, bodyFor, {
				rate: 30,
				// (The ball at the floor.)
				wall: 0,
				lapse: true,
			});
			assert.isBelow(moment.ball.z, 0.45);
			const f = { cam, tl, moment, bodyFor, venue: {} };
			const put = putBy(() => {
				for (const it of hoopsAndBalls(
					f as unknown as Parameters<typeof hoopsAndBalls>[0],
					"name",
				)) {
					it.draw(ctx);
				}
			});
			assert.isBelow(put, 10);
		}
	});
});
