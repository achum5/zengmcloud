import { RIM_INSET } from "../courtSpots.ts";
import type { CourtTimeline, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { type AnimName, contestWith } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

// A HAND UP ON THE WAY OUT. A man running out at one who has just caught it
// where he can shoot it gets a hand up at him as he gets there, whether he
// shoots it or not - and has it down again once he is stood in front of him,
// or the man has put it on the floor or got rid of it. (Of the quick ones in
// two games' film of 2026-12-21, about half; ours, not one: who runs out at
// whom is the floor's own doing, and the floor only moves them.) Read off
// where everybody really is, as who goes up at a shot is (see rimWall.ts).

// Caught this far from the rim (feet).
const FROM_RIM: [number, number] = [18, 31];
// Coming at him this fast (ft/s), his hand starts up as he gets this near.
const COMING = 6;
const HAND_FROM = 8.5;
// Not from any nearer than this: he was on him already.
const FAR_ENOUGH = 8.5;
// From this long before he has it to this long after (ms), looked at this
// often.
const BEFORE = 250;
const AFTER = 1100;
const LOOK_MS = 50;
// Up till he has all but stopped coming (ft/s) for this long (ms) - or the
// man goes (ft/s) - and no longer than this in all.
const THERE = 1.5;
const THERE_MS = 200;
const GOES = 7.5;
const MOST = 1000;
const LEAST = 450;
// (Thrown at a spot lower than this, feet, it is a bounce pass, not a shot.)
const THROWN_LOW = 4;
// Up at a shot this soon after, it stays up for that (ms).
const SHOT_SOON = 500;
// The share of them, a poor defender's, and that much more a sharp one's.
const SHARE: [number, number] = [0.35, 0.45];

const CONTESTS = new Set<AnimName>(["contest", "contestTwo", "contestFace"]);

const apart = (a: Pt, b: Pt): number => {
	const dx = a.x - b.x;
	const dy = a.y - b.y;
	return Math.sqrt(dx * dx + dy * dy);
};

// The stretch his hand is up for one catch, if he is running out at him.
const handUp = (
	tr: Track,
	catcher: Track,
	caught: number,
	gone: number,
): { t0: number; t1: number } | undefined => {
	const s = LOOK_MS / 1000;
	let P = floorSpotOf(tr, caught - BEFORE - LOOK_MS);
	let C = floorSpotOf(catcher, caught - BEFORE - LOOK_MS);
	let far = false;
	let t0: number | undefined;
	let still = 0;
	const till = Math.min(caught + AFTER, gone + LOOK_MS);
	for (let t = caught - BEFORE; ; t += LOOK_MS) {
		const Q = floorSpotOf(tr, t);
		const D = floorSpotOf(catcher, t);
		if (!P || !C || !Q || !D) {
			return undefined;
		}
		const d = apart(Q, D);
		// (His own way to him: not the man coming to him.)
		const coming = (apart(P, D) - d) / s;
		const goes = apart(C, D) / s;
		P = Q;
		C = D;
		far ||= d > FAR_ENOUGH;
		if (t0 === undefined) {
			if (t > till) {
				return undefined;
			}
			if (far && d <= HAND_FROM && goes < GOES) {
				if (coming < COMING) {
					return undefined;
				}
				t0 = t;
			}
			continue;
		}
		still = coming < THERE ? still + LOOK_MS : 0;
		if (
			still >= THERE_MS ||
			goes > GOES ||
			t > gone + LOOK_MS ||
			t - t0 >= MOST
		) {
			return { t0, t1: Math.max(t, t0 + LEAST) };
		}
	}
};

const putUp = (
	tr: Track,
	{ t0, t1 }: { t0: number; t1: number },
	look: Pt,
): void => {
	let end = t1;
	for (const a of tr.acts) {
		if (a.t1 <= t0 || a.t0 >= t1 + SHOT_SOON) {
			continue;
		}
		if (CONTESTS.has(a.anim) && a.t0 > t0) {
			// (Up at the shot, his hand up there from now.)
			const D = a.t1 - t0;
			const at = (u: number) => (a.t0 + u * (a.t1 - a.t0) - t0) / D;
			tr.acts = tr.acts.map((b) =>
				b === a
					? {
							...a,
							t0,
							...(a.jump
								? {
										jump: [at(a.jump[0]), at(a.jump[1]), a.jump[2]] as [
											number,
											number,
											number,
										],
									}
								: {}),
						}
					: b,
			);
			return;
		}
		if (a.t0 <= t0) {
			return;
		}
		end = Math.min(end, a.t0);
	}
	if (end - t0 < LEAST) {
		return;
	}
	tr.acts.push({ t0, t1: end, anim: contestWith(tr.pid), look: { ...look } });
	tr.acts.sort((a, b) => a.t0 - b.t0);
};

// Every catch from `from` on. (`level`: how much of a rating a man has, 0 to
// 1, if he is rated.) After who goes up at each shot is settled.
export const handsOnTheWayOut = (
	tl: CourtTimeline,
	level: (pid: number, keys: RatingKey[]) => number | undefined,
	from = -Infinity,
): void => {
	// (Who threw it last, and not at the rim: a bounce pass is thrown at the
	// floor, and comes up off it to him.)
	let by: { pid: number; t0: number } | undefined;
	for (const [i, s] of tl.ball.entries()) {
		if (s.kind !== "fly") {
			if (s.kind === "hold") {
				by = undefined;
			}
			continue;
		}
		if ("pid" in s.from) {
			by =
				s.dead || (!("pid" in s.to) && s.to.z > THROWN_LOW)
					? undefined
					: { pid: s.from.pid, t0: s.t0 };
		}
		if (!by || !("pid" in s.to) || by.t0 < from) {
			continue;
		}
		const catcher = tl.tracks.get(s.to.pid);
		if (!catcher || tl.tracks.get(by.pid)?.team !== catcher.team) {
			continue;
		}
		const caught = s.t1;
		const C = floorSpotOf(catcher, caught);
		const toRim =
			C &&
			apart(C, {
				x: C.x < COURT_W / 2 ? RIM_INSET : COURT_W - RIM_INSET,
				y: COURT_H / 2,
			});
		if (toRim === undefined || toRim < FROM_RIM[0] || toRim > FROM_RIM[1]) {
			continue;
		}
		const next = tl.ball
			.slice(i + 1, i + 12)
			.find((b) => b.kind === "fly" && "pid" in b.from);
		const off = next?.t0 ?? Infinity;
		const beat = Math.round(caught / 11);
		for (const tr of tl.tracks.values()) {
			if (tr.pid < 0 || tr.team === catcher.team) {
				continue;
			}
			const share = SHARE[0] + SHARE[1] * (level(tr.pid, ["diq"]) ?? 0.5);
			if (hash01(tr.pid * 11 + 5, beat) >= share) {
				continue;
			}
			const up = handUp(tr, catcher, caught, off);
			if (up) {
				putUp(tr, up, C!);
			}
		}
	}
};
