import { clearsHim, CLEARED, newSolid, solidInto } from "../ownBody.ts";
import { type Body, bodyOf, type Limb, MESH_BUILD, type V3 } from "../poses.ts";
import { carriedOn } from "../moves/retarget.ts";
import { facingOf, N3 } from "./body.ts";

// HIS ARMS GO ROUND HIMSELF, as he is DRAWN. Whose arms he has (see arms.ts) is a real
// man's of other legs than his, and the man drawn is none of the two: every bone of him
// goes the way the network has it, as long as the drawn man's is (see moves/retarget.ts),
// and that one is shorter in the trunk and wider in the hips than men are - his hands
// hang half a foot further down by his thighs, and went through them (one frame in
// fourteen an inch or more, men with markers never).
//
// So the frames just made are looked at as they will be drawn, and an arm that is in him
// goes round him by as much as it takes (ownBody.ts, the same shape the picture is
// checked with). Not that frame alone: he sees his leg there. His hand is on its way
// round it WAY frames before and after, the less the further off, so it goes by in one
// swing, no faster than it was going. Looked at half way between two frames as well: a
// running man's hand is past his thigh in less than one.

const WAY = 4;
// (So many goes: what one leaves in him, half way round or by another of his legs, the
// next has.)
const GOES = 3;
const MOST = 64;
// (Of either arm a frame: how far its elbow and its wrist go. And of it all once more,
// what there is still to go, half frames between.)
const SIX = 6;
const ON = new Float64Array(MOST * SIX);
const LEFT = new Float64Array(MOST * 2 * SIX);
const FAR = new Float64Array(MOST * 2);
// (Gone anywhere in the last go: the others are as clear of him as they were.)
const WENT = new Uint8Array(MOST);
const SPREAD = Float64Array.from({ length: WAY }, (_, k) => {
	const u = 1 - (k / WAY) ** 2;
	return u * u;
});
// (A build on the thick side of the league's: what is clear of him is clear of most.)
let drawn: Body | undefined;
const HIM = newSolid();

type Bones = ReturnType<typeof carriedOn>["sk"];
const point = (): V3 => ({ f: 0, s: 0, u: 0 });
const limb = (): Limb & { tip: V3 } => ({
	root: point(),
	mid: point(),
	end: point(),
	tip: point(),
});
const HALF: Bones = {
	pelvis: point(),
	chest: point(),
	head: point(),
	legR: limb(),
	legL: limb(),
	armR: limb(),
	armL: limb(),
};
const ARM = limb();
const halfWay = (o: V3, a: V3, b: V3): void => {
	o.f = (a.f + b.f) / 2;
	o.s = (a.s + b.s) / 2;
	o.u = (a.u + b.u) / 2;
};
const LIMBS = ["legR", "legL", "armR", "armL"] as const;
const between = (a: Bones, b: Bones): Bones => {
	for (const k of ["pelvis", "chest", "head"] as const) {
		halfWay(HALF[k], a[k], b[k]);
	}
	for (const k of LIMBS) {
		for (const p of ["root", "mid", "end", "tip"] as const) {
			halfWay(HALF[k][p]!, a[k][p]!, b[k][p]!);
		}
	}
	return HALF;
};
// (`b` as far from `a` as `is` was from `of`.)
const asLong = (a: V3, b: V3, of: V3, is: V3): void => {
	const was = Math.sqrt(
		(is.f - of.f) ** 2 + (is.s - of.s) ** 2 + (is.u - of.u) ** 2,
	);
	const now = Math.sqrt((b.f - a.f) ** 2 + (b.s - a.s) ** 2 + (b.u - a.u) ** 2);
	const k = was / Math.max(1e-6, now);
	b.f = a.f + (b.f - a.f) * k;
	b.s = a.s + (b.s - a.s) * k;
	b.u = a.u + (b.u - a.u) * k;
};
// (His arm with its elbow and its wrist gone that far, each bone its own length.)
const gone = (arm: Limb, by: (k: number) => number): Limb => {
	const { root, mid, end } = arm;
	const tip = arm.tip!;
	const o = ARM;
	o.root = root;
	o.mid.f = mid.f + by(0);
	o.mid.s = mid.s + by(1);
	o.mid.u = mid.u + by(2);
	asLong(root, o.mid, root, mid);
	o.end.f = end.f + by(3);
	o.end.s = end.s + by(4);
	o.end.u = end.u + by(5);
	asLong(o.mid, o.end, mid, end);
	o.tip.f = o.end.f + tip.f - end.f;
	o.tip.s = o.end.s + tip.s - end.s;
	o.tip.u = o.end.u + tip.u - end.u;
	return o;
};

// The frames `from` to `to` of `X` (N3 numbers each), his joints as the network has
// them, `jointsOf` them as the picture reads them (see men.ts): how much of each arm is
// free to go round him at a frame, `free` (0: it has the ball). `same`: those frames as
// he goes on from them, moved as they are.
export const roundHimself = (
	X: Float32Array,
	from: number,
	to: number,
	jointsOf: (f: number, yaw: number) => Float32Array,
	free: (f: number, left: boolean) => number,
	same?: (f: number) => { X: Float32Array; at: number } | undefined,
): void => {
	const n = Math.min(MOST, to - from);
	drawn ??= bodyOf(79, 225, MESH_BUILD);
	const yaws: number[] = [];
	const bones: Bones[] = [];
	for (let i = 0; i < n; i++) {
		const yaw = facingOf(X, (from + i) * N3);
		yaws.push(yaw);
		bones.push(carriedOn(drawn, jointsOf(from + i, yaw)).sk);
	}
	for (const left of [false, true]) {
		const side = left ? 1 : -1;
		const own = left ? "armL" : "armR";
		const share = bones.map((_, i) => free(from + i, left));
		ON.fill(0, 0, n * SIX);
		WENT.fill(1);
		let any = false;
		for (let go = 0; go < GOES; go++) {
			let still = false;
			for (let h = 0; h < 2 * n - 1; h++) {
				FAR[h] = 0;
				const i = h >> 1;
				const j = (h + 1) >> 1;
				const w = Math.min(share[i]!, share[j]!);
				if (w <= 0 || !(WENT[i]! || WENT[j]!)) {
					continue;
				}
				const sk = i === j ? bones[i]! : between(bones[i]!, bones[j]!);
				const arm = gone(
					sk[own],
					(k) => (ON[i * SIX + k]! + ON[j * SIX + k]!) / 2,
				);
				solidInto(HIM, drawn, sk, 0, 0);
				if (!clearsHim(HIM, arm, side)) {
					continue;
				}
				const c = CLEARED;
				const o = h * SIX;
				LEFT[o] = (c.mf - arm.mid.f) * w;
				LEFT[o + 1] = (c.ms - arm.mid.s) * w;
				LEFT[o + 2] = (c.mu - arm.mid.u) * w;
				LEFT[o + 3] = (c.ef - arm.end.f) * w;
				LEFT[o + 4] = (c.es - arm.end.s) * w;
				LEFT[o + 5] = (c.eu - arm.end.u) * w;
				let far = 0;
				for (let k = 3; k < SIX; k++) {
					far += LEFT[o + k]! ** 2;
				}
				let elbow = 0;
				for (let k = 0; k < 3; k++) {
					elbow += LEFT[o + k]! ** 2;
				}
				FAR[h] = Math.sqrt(Math.max(far, elbow));
				still ||= FAR[h]! > 0.01;
			}
			if (!still) {
				break;
			}
			any = true;
			// (As far as the furthest of those near it has it go, the way they all do.)
			for (let i = 0; i < n; i++) {
				let most = 0;
				WENT[i] = 0;
				const way = [0, 0, 0, 0, 0, 0];
				for (
					let h = Math.max(0, 2 * (i - WAY) + 1);
					h < Math.min(2 * n - 1, 2 * (i + WAY));
					h++
				) {
					if (FAR[h]! <= 0) {
						continue;
					}
					// (Half a frame off is none: it has to be all there at both.)
					const off = Math.max(0, Math.abs(h / 2 - i) - 0.5);
					const at = Math.floor(off);
					const s =
						SPREAD[at]! + ((SPREAD[at + 1] ?? 0) - SPREAD[at]!) * (off - at);
					const far = FAR[h]! * s;
					most = Math.max(most, far);
					for (let k = 0; k < SIX; k++) {
						way[k]! += LEFT[h * SIX + k]! * s * far;
					}
				}
				if (most <= 0) {
					continue;
				}
				WENT[i] = 1;
				const long = Math.sqrt(
					Math.max(
						way[0]! ** 2 + way[1]! ** 2 + way[2]! ** 2,
						way[3]! ** 2 + way[4]! ** 2 + way[5]! ** 2,
					),
				);
				for (let k = 0; k < SIX; k++) {
					ON[i * SIX + k]! += (way[k]! / Math.max(1e-9, long)) * most;
				}
			}
		}
		if (!any) {
			continue;
		}
		const [a, e, w, g] = (left ? [0, 2, 4, 18] : [1, 3, 5, 19]).map(
			(p) => p * 3,
		) as [number, number, number, number];
		for (let i = 0; i < n; i++) {
			const o = i * SIX;
			if (!ON.subarray(o, o + SIX).some((x) => x !== 0)) {
				continue;
			}
			const arm = gone(bones[i]![own], (k) => ON[o + k]!);
			const cos = Math.cos(yaws[i]!);
			const sin = Math.sin(yaws[i]!);
			const ways = [
				[arm.root, arm.mid],
				[arm.mid, arm.end],
			] as const;
			const put = (Y: Float32Array, at: number) => {
				const long = (p: number, q: number) =>
					Math.sqrt(
						(Y[at + p]! - Y[at + q]!) ** 2 +
							(Y[at + p + 1]! - Y[at + q + 1]!) ** 2 +
							(Y[at + p + 2]! - Y[at + q + 2]!) ** 2,
					);
				const upper = long(a, e);
				const fore = long(e, w);
				const hand = [0, 1, 2].map((c) => Y[at + g + c]! - Y[at + w + c]!);
				for (const [[p, q], l, was, is] of [
					[ways[0], upper, a, e],
					[ways[1], fore, e, w],
				] as const) {
					const f = q.f - p.f;
					const s = q.s - p.s;
					const u = q.u - p.u;
					const k = l / Math.max(1e-6, Math.sqrt(f * f + s * s + u * u));
					Y[at + is] = Y[at + was]! + (f * cos - s * sin) * k;
					Y[at + is + 1] = Y[at + was + 1]! + (f * sin + s * cos) * k;
					Y[at + is + 2] = Y[at + was + 2]! + u * k;
				}
				for (let c = 0; c < 3; c++) {
					Y[at + g + c] = Y[at + w + c]! + hand[c]!;
				}
			};
			put(X, (from + i) * N3);
			const on = same?.(from + i);
			if (on) {
				put(on.X, on.at);
			}
		}
	}
};
