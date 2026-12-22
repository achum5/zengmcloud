import type { Skeleton, V3 } from "./poses.ts";

// SOMETHING HELD UP IN BOTH HANDS TO LOOK AT (see poses.ts Pose.inHands):
// his phone, his hand of cards - its face up square to his eyes, the foot of
// it in his hands, a hand round each side of it, his fingers behind it and
// his thumbs over its face. Points in its own frame (feet: up its length
// from its middle, to its left, out of its face), as tools/court3d-arena/
// held.py builds it (see gpu/gear.ts, benchHeld.ts).
//
// His left wrist (his right's the other side of it): below its foot, out
// past its side, behind it.
export const IN_HANDS_WRIST: V3 = { f: -0.3, s: 0.19, u: -0.1 };
// The way his left hand's fingers go from his wrist (his right's in from
// the other side): up behind it and in toward its middle.
export const IN_HANDS_FINGERS: V3 = { f: 0.8, s: -0.45, u: 0 };
// How far each elbow swings out (degrees): out past the side of a loose
// shirt (at 12 his forearms were in it from his elbows to his wrists).
export const IN_HANDS_FLARE = 34;
// How much his palms face its back (up to his eyes, under it), and how much
// each other's (in round its sides).
export const IN_HANDS_PALM = { face: 0.8, in: 0.6 } as const;

type Frame = { o: V3; f: V3; s: V3; u: V3 };
const unit = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};
const cross = (a: V3, b: V3): V3 => ({
	f: a.s * b.u - a.u * b.s,
	s: a.u * b.f - a.f * b.u,
	u: a.f * b.s - a.s * b.f,
});

// How far back toward him its face is tipped at the least (of straight
// up): its top away from him, however far over it his head is bowed.
export const IN_HANDS_TIP_LEAST = 0.34;
// Its frame as he holds it up (his frame), its middle at `at` and his eye
// at `eye`: its face to his eye, up its length as near straight up as that
// lets it, to its left his left.
export const inHandsAt = (at: V3, eye: V3): Frame => {
	let u = unit({ f: eye.f - at.f, s: eye.s - at.s, u: eye.u - at.u });
	if (u.f > -IN_HANDS_TIP_LEAST) {
		const k = Math.sqrt(
			Math.max(0, 1 - IN_HANDS_TIP_LEAST * IN_HANDS_TIP_LEAST - u.s * u.s) /
				Math.max(1e-6, u.u * u.u),
		);
		u = unit({ f: -IN_HANDS_TIP_LEAST, s: u.s, u: u.u * k });
	}
	const f = unit({ f: -u.f * u.u, s: -u.s * u.u, u: 1 - u.u * u.u });
	return { o: at, f, s: cross(u, f), u };
};

// A point of it (its frame) in his.
export const inHandsPoint = (fr: Frame, p: V3): V3 => ({
	f: fr.o.f + fr.f.f * p.f + fr.s.f * p.s + fr.u.f * p.u,
	s: fr.o.s + fr.f.s * p.f + fr.s.s * p.s + fr.u.s * p.u,
	u: fr.o.u + fr.f.u * p.f + fr.s.u * p.s + fr.u.u * p.u,
});
// A way in it (its frame), in his.
export const inHandsWay = (fr: Frame, p: V3): V3 => ({
	f: fr.f.f * p.f + fr.s.f * p.s + fr.u.f * p.u,
	s: fr.f.s * p.f + fr.s.s * p.s + fr.u.s * p.u,
	u: fr.f.u * p.f + fr.s.u * p.s + fr.u.u * p.u,
});

// Where it is, as his hands hold it (`sk` his skeleton as he is posed):
// across from his right wrist to his left, up the way his fingers go
// between them - back out from his wrists to its middle.
export const inHandsOf = (sk: Skeleton): Frame => {
	const R = sk.armR;
	const L = sk.armL;
	const s = unit({
		f: L.end.f - R.end.f,
		s: L.end.s - R.end.s,
		u: L.end.u - R.end.u,
	});
	const rt = R.tip ?? R.end;
	const lt = L.tip ?? L.end;
	const d = {
		f: rt.f - R.end.f + lt.f - L.end.f,
		s: rt.s - R.end.s + lt.s - L.end.s,
		u: rt.u - R.end.u + lt.u - L.end.u,
	};
	const k = d.f * s.f + d.s * s.s + d.u * s.u;
	const x = unit({ f: d.f - s.f * k, s: d.s - s.s * k, u: d.u - s.u * k });
	// (Its fingers' way up it, and out of its face, as IN_HANDS_FINGERS has
	// them: turned back from that to straight up it.)
	const a = Math.atan2(IN_HANDS_FINGERS.u, IN_HANDS_FINGERS.f);
	const c = Math.cos(a);
	const sn = Math.sin(a);
	const sx = cross(s, x);
	const f = unit({
		f: x.f * c + sx.f * sn,
		s: x.s * c + sx.s * sn,
		u: x.u * c + sx.u * sn,
	});
	const u = cross(f, s);
	const w = IN_HANDS_WRIST;
	return {
		o: {
			f: (R.end.f + L.end.f) / 2 - f.f * w.f - u.f * w.u,
			s: (R.end.s + L.end.s) / 2 - f.s * w.f - u.s * w.u,
			u: (R.end.u + L.end.u) / 2 - f.u * w.f - u.u * w.u,
		},
		f,
		s,
		u,
	};
};
